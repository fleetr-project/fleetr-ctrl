//! Automatic node packing: the sans-IO decision core (fleetr-ctrl#37).
//!
//! [`plan_packing`] is a pure, deterministic function of Node capacities,
//! Pod requests/move costs, and a [`PackConfig`]. It proposes Pod moves
//! that empty the least-loaded Nodes first (so a caller can later drain
//! and sleep them), without exceeding any target Node's usable capacity
//! in either resource dimension (CPU or memory) and without moving a Pod
//! whose move cost forbids it. It performs no
//! moves itself; draining/sleeping Nodes, power/scale-in plugin hooks,
//! scheduler placement changes, and wiring into the server loop are
//! follow-up work.
//!
//! Algorithm: candidate Nodes are tried in ascending dominant-load order
//! (the larger of used/capacity over CPU and memory, name as tie-break).
//! For each candidate, its Pods are placed first-fit-decreasing by
//! dominant-resource share (the larger of CPU request / candidate CPU
//! capacity and memory request / candidate memory capacity; CPU request,
//! memory request, then name break ties) within each move-cost tier, onto
//! target Nodes ordered fullest-first by dominant load (name as
//! tie-break). Emptying is atomic per Node: if
//! every Pod on the candidate has a feasible target, all moves are
//! committed and the Node is reported empty; otherwise no move from that
//! Node is proposed and the Node is reported blocked with the Pod and
//! reason that stopped it. A half-emptied Node is never proposed.
//!
//! Rules:
//! - Capacity headroom: per dimension, a target may only be filled up to
//!   `capacity * (100 - headroom_percent) / 100` (integer math), and a
//!   placement is feasible only if both dimensions fit. A target already
//!   over its usable capacity in either dimension receives nothing. A Pod
//!   already on a Node counts against that Node's load even if the Node
//!   starts over its usable capacity; the planner just never adds to it
//!   beyond the usable limit.
//! - Targets must stay awake: moves only land on Nodes that currently
//!   hold Pods (counting moves already committed in this plan) and are
//!   not themselves being emptied. A Node that receives a committed
//!   move is a consolidation target and is no longer tried as a
//!   candidate in the same plan. Moving Pods onto an already-empty
//!   Node would not reduce the number of occupied Nodes, so an empty
//!   Node is never a target, and the last occupied Node is never a
//!   candidate. `min_awake_nodes` raises that floor.
//! - Move cost: [`MoveCost::Forbidden`] Pods (stateful / volume-bound
//!   Pods that must not move) block their Node outright.
//!   [`MoveCost::High`] Pods are placed after all [`MoveCost::Normal`]
//!   Pods of the same Node (first-fit-decreasing within each tier), so a
//!   plan that fails does so on cheap Pods before expensive ones are
//!   considered, and committed move lists order expensive moves last.
//! - Anti-affinity: Pods sharing an `anti_affinity_group` must not end
//!   up on the same Node. The check covers Pods already on the target
//!   and Pods this plan moves onto it.
//!
//! Integration wiring must supply both CPU and memory figures (Node
//! capacities and Pod requests, each dimension in one consistent unit);
//! there is no CPU-only fallback that would silently ignore memory.
//!
//! Input hygiene: duplicate Node or Pod names keep the first entry in
//! sorted order, and a Pod naming an unknown Node is reported in
//! [`PackingPlan::invalid_pods`] and otherwise ignored. Sorting every
//! input before deciding makes the plan independent of input order:
//! same input set, same plan.
//!
//! The default headroom in [`PackConfig`] is a hypothesis: it is
//! unverified without real load. Verification is a simulator run with
//! synthetic load measuring how often packing flaps (Pods moved back by
//! the scheduler) at each headroom, which is a follow-up, not this
//! slice.

use std::collections::{BTreeMap, BTreeSet};

/// Packing parameters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PackConfig {
    /// Percent of each Node's capacity kept free on targets. Values
    /// above 100 are clamped to 100 (nothing may move onto any Node).
    pub headroom_percent: u32,
    /// Never empty a Node if that would leave fewer than this many
    /// occupied Nodes. Values below 1 are clamped to 1: emptying the
    /// last occupied Node gains nothing.
    pub min_awake_nodes: usize,
}

impl Default for PackConfig {
    /// Hypothesis defaults (see the module docs): keep 10% of every
    /// target free, and always keep at least one Node awake.
    fn default() -> Self {
        Self {
            headroom_percent: 10,
            min_awake_nodes: 1,
        }
    }
}

/// A resource dimension packing accounts for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PackDimension {
    Cpu,
    Memory,
}

/// One Node and its total capacities, in the same units as the matching
/// Pod requests (for example millicpu and bytes).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackNode {
    pub name: String,
    pub cpu_capacity: u64,
    pub memory_capacity: u64,
}

/// How expensive moving a Pod is.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum MoveCost {
    /// Ordinary stateless Pod; moved first.
    Normal,
    /// Stateful or volume-bound Pod that may move, but only after every
    /// `Normal` Pod on its Node has been placed.
    High,
    /// Must not move (for example bound to a Node-local volume). Its
    /// Node cannot be emptied.
    Forbidden,
}

/// One Pod, where it runs, and what moving it costs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackPod {
    pub name: String,
    pub node: String,
    /// Requested CPU, in the same unit as [`PackNode::cpu_capacity`].
    pub cpu_request: u64,
    /// Requested memory, in the same unit as
    /// [`PackNode::memory_capacity`].
    pub memory_request: u64,
    pub move_cost: MoveCost,
    /// Pods sharing a group must not share a Node; `None` means no
    /// anti-affinity constraint.
    pub anti_affinity_group: Option<String>,
}

/// Everything one packing tick observes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PackInput {
    pub nodes: Vec<PackNode>,
    pub pods: Vec<PackPod>,
    pub config: PackConfig,
}

/// One proposed Pod move, in plan order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackMove {
    pub pod: String,
    pub from_node: String,
    pub to_node: String,
}

/// Why a Node cannot be emptied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PackBlockReason {
    /// A Pod on the Node has [`MoveCost::Forbidden`].
    ImmovablePod,
    /// No awake target has room for the Pod within the headroom limit.
    /// The dimension named is the one that stopped the placement:
    /// [`PackDimension::Memory`] when some awake target had CPU room
    /// but no target fit in both dimensions, otherwise
    /// [`PackDimension::Cpu`].
    NoTargetCapacity(PackDimension),
    /// Some awake target has room, but every such target already holds
    /// (or is planned to receive) a Pod from the same anti-affinity
    /// group.
    AntiAffinityConflict,
}

/// A Node that stays awake, with the Pod that blocks emptying it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockedNode {
    pub node: String,
    pub pod: String,
    pub reason: PackBlockReason,
}

/// The packing plan for one tick.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PackingPlan {
    /// Proposed moves, ordered by candidate Node (least dominant-loaded
    /// first), then move-cost tier, then dominant-resource share
    /// descending, then Pod name.
    pub moves: Vec<PackMove>,
    /// Nodes with no Pods after the plan (including Nodes that were
    /// already empty), sorted by name. These are the Nodes a caller may
    /// drain and sleep.
    pub emptied_nodes: Vec<String>,
    /// Occupied Nodes that could not be emptied, in the order they were
    /// tried (least loaded first).
    pub blocked_nodes: Vec<BlockedNode>,
    /// Pods naming a Node that is not in the input, sorted by name.
    /// They take no part in the plan.
    pub invalid_pods: Vec<String>,
}

/// Usable capacity of a Node under the headroom rule.
fn usable_capacity(capacity: u64, headroom_percent: u32) -> u64 {
    let headroom = u128::from(headroom_percent.min(100));
    (u128::from(capacity) * (100 - headroom) / 100) as u64
}

/// Compare load ratios `used_a / cap_a` vs `used_b / cap_b` without
/// floating point. A zero-capacity Node counts as fully loaded.
fn load_cmp(used_a: u64, cap_a: u64, used_b: u64, cap_b: u64) -> std::cmp::Ordering {
    let lhs = u128::from(used_a) * u128::from(cap_b.max(1));
    let rhs = u128::from(used_b) * u128::from(cap_a.max(1));
    lhs.cmp(&rhs)
}

/// The dominant load of a Node as a `(used, capacity)` pair: whichever
/// of CPU and memory has the larger used/capacity ratio (CPU on a tie).
fn dominant_load(used: (u64, u64), capacity: (u64, u64)) -> (u64, u64) {
    if load_cmp(used.1, capacity.1, used.0, capacity.0) == std::cmp::Ordering::Greater {
        (used.1, capacity.1)
    } else {
        (used.0, capacity.0)
    }
}

/// Compare two Nodes' dominant loads; `used`/`capacity` are
/// `(cpu, memory)` pairs.
fn dominant_cmp(
    used_a: (u64, u64),
    cap_a: (u64, u64),
    used_b: (u64, u64),
    cap_b: (u64, u64),
) -> std::cmp::Ordering {
    let a = dominant_load(used_a, cap_a);
    let b = dominant_load(used_b, cap_b);
    load_cmp(a.0, a.1, b.0, b.1)
}

/// Plan Pod moves that empty the least-loaded Nodes. See the module
/// docs for the algorithm and rules.
pub fn plan_packing(input: &PackInput) -> PackingPlan {
    // Sort copies of the input so the plan does not depend on the
    // caller's ordering, then drop duplicate names deterministically.
    let mut nodes = input.nodes.clone();
    nodes.sort_by(|a, b| {
        a.name
            .cmp(&b.name)
            .then(a.cpu_capacity.cmp(&b.cpu_capacity))
            .then(a.memory_capacity.cmp(&b.memory_capacity))
    });
    nodes.dedup_by(|a, b| a.name == b.name);
    // (cpu, memory) capacity per Node.
    let capacity: BTreeMap<&str, (u64, u64)> = nodes
        .iter()
        .map(|n| (n.name.as_str(), (n.cpu_capacity, n.memory_capacity)))
        .collect();

    let mut pods = input.pods.clone();
    pods.sort_by(|a, b| {
        a.name
            .cmp(&b.name)
            .then(a.node.cmp(&b.node))
            .then(b.cpu_request.cmp(&a.cpu_request))
            .then(b.memory_request.cmp(&a.memory_request))
            .then(a.move_cost.cmp(&b.move_cost))
            .then(a.anti_affinity_group.cmp(&b.anti_affinity_group))
    });
    pods.dedup_by(|a, b| a.name == b.name);

    let mut plan = PackingPlan::default();
    // Planned placement state: used capacity and anti-affinity groups
    // per Node, updated as moves commit.
    // (cpu, memory) used per Node.
    let mut used: BTreeMap<&str, (u64, u64)> =
        nodes.iter().map(|n| (n.name.as_str(), (0, 0))).collect();
    let mut groups: BTreeMap<&str, BTreeSet<&str>> = nodes
        .iter()
        .map(|n| (n.name.as_str(), BTreeSet::new()))
        .collect();
    let mut pods_on: BTreeMap<&str, Vec<&PackPod>> = nodes
        .iter()
        .map(|n| (n.name.as_str(), Vec::new()))
        .collect();
    for pod in &pods {
        match pods_on.get_mut(pod.node.as_str()) {
            Some(list) => {
                list.push(pod);
                let total = used.get_mut(pod.node.as_str()).expect("node known");
                total.0 = total.0.saturating_add(pod.cpu_request);
                total.1 = total.1.saturating_add(pod.memory_request);
                if let Some(group) = &pod.anti_affinity_group {
                    groups
                        .get_mut(pod.node.as_str())
                        .expect("node known")
                        .insert(group.as_str());
                }
            }
            None => plan.invalid_pods.push(pod.name.clone()),
        }
    }
    plan.invalid_pods.sort();

    let min_awake = input.config.min_awake_nodes.max(1);
    let mut emptied: BTreeSet<&str> = nodes
        .iter()
        .map(|n| n.name.as_str())
        .filter(|name| pods_on[name].is_empty())
        .collect();
    // Candidates: occupied Nodes, least loaded first. Load is measured
    // on the input placement, so the order is fixed before any move.
    let mut candidates: Vec<&str> = nodes
        .iter()
        .map(|n| n.name.as_str())
        .filter(|name| !pods_on[name].is_empty())
        .collect();
    candidates
        .sort_by(|a, b| dominant_cmp(used[a], capacity[a], used[b], capacity[b]).then(a.cmp(b)));

    let mut received: BTreeSet<&str> = BTreeSet::new();
    for candidate in candidates {
        if received.contains(candidate) {
            continue;
        }
        let occupied = nodes
            .iter()
            .map(|n| n.name.as_str())
            .filter(|name| !emptied.contains(name))
            .count();
        if occupied <= min_awake {
            break;
        }
        // Place this Node's Pods tentatively; commit only if all fit.
        let mut order: Vec<&PackPod> = pods_on[candidate].clone();
        order.sort_by(|a, b| {
            a.move_cost.cmp(&b.move_cost).then_with(|| {
                // First-fit-decreasing by dominant-resource share
                // against the candidate Node's capacities.
                let share_a = dominant_load((a.cpu_request, a.memory_request), capacity[candidate]);
                let share_b = dominant_load((b.cpu_request, b.memory_request), capacity[candidate]);
                load_cmp(share_b.0, share_b.1, share_a.0, share_a.1)
                    .then(b.cpu_request.cmp(&a.cpu_request))
                    .then(b.memory_request.cmp(&a.memory_request))
                    .then(a.name.cmp(&b.name))
            })
        });
        let mut trial_used = used.clone();
        let mut trial_groups = groups.clone();
        let mut trial_moves: Vec<PackMove> = Vec::new();
        let mut blocked: Option<BlockedNode> = None;
        for pod in order {
            if pod.move_cost == MoveCost::Forbidden {
                blocked = Some(BlockedNode {
                    node: candidate.to_string(),
                    pod: pod.name.clone(),
                    reason: PackBlockReason::ImmovablePod,
                });
                break;
            }
            // Targets: awake Nodes other than the candidate, fullest
            // first so Pods consolidate instead of spreading.
            let mut targets: Vec<&str> = nodes
                .iter()
                .map(|n| n.name.as_str())
                .filter(|name| *name != candidate && !emptied.contains(name))
                .collect();
            targets.sort_by(|a, b| {
                dominant_cmp(trial_used[b], capacity[b], trial_used[a], capacity[a]).then(a.cmp(b))
            });
            let mut room_but_conflict = false;
            // Some target had CPU room, so memory is what stopped the
            // placement if no target fits in both dimensions.
            let mut cpu_room_somewhere = false;
            let mut placed = None;
            for target in targets {
                let usable_cpu = usable_capacity(capacity[target].0, input.config.headroom_percent);
                let usable_memory =
                    usable_capacity(capacity[target].1, input.config.headroom_percent);
                // Compare in u128: saturating u64 addition would make
                // a full u64::MAX target look like it still fits.
                if u128::from(trial_used[target].0) + u128::from(pod.cpu_request)
                    > u128::from(usable_cpu)
                {
                    continue;
                }
                cpu_room_somewhere = true;
                if u128::from(trial_used[target].1) + u128::from(pod.memory_request)
                    > u128::from(usable_memory)
                {
                    continue;
                }
                if let Some(group) = &pod.anti_affinity_group {
                    if trial_groups[target].contains(group.as_str()) {
                        room_but_conflict = true;
                        continue;
                    }
                }
                placed = Some(target);
                break;
            }
            match placed {
                Some(target) => {
                    let total = trial_used.get_mut(target).expect("node known");
                    total.0 = total.0.saturating_add(pod.cpu_request);
                    total.1 = total.1.saturating_add(pod.memory_request);
                    if let Some(group) = &pod.anti_affinity_group {
                        trial_groups
                            .get_mut(target)
                            .expect("node known")
                            .insert(group.as_str());
                    }
                    trial_moves.push(PackMove {
                        pod: pod.name.clone(),
                        from_node: candidate.to_string(),
                        to_node: target.to_string(),
                    });
                }
                None => {
                    blocked = Some(BlockedNode {
                        node: candidate.to_string(),
                        pod: pod.name.clone(),
                        reason: if room_but_conflict {
                            PackBlockReason::AntiAffinityConflict
                        } else if cpu_room_somewhere {
                            PackBlockReason::NoTargetCapacity(PackDimension::Memory)
                        } else {
                            PackBlockReason::NoTargetCapacity(PackDimension::Cpu)
                        },
                    });
                    break;
                }
            }
        }
        match blocked {
            Some(blocked) => plan.blocked_nodes.push(blocked),
            None => {
                for m in &trial_moves {
                    received.insert(
                        nodes
                            .iter()
                            .map(|n| n.name.as_str())
                            .find(|name| *name == m.to_node)
                            .expect("node known"),
                    );
                }
                used = trial_used;
                groups = trial_groups;
                plan.moves.extend(trial_moves);
                emptied.insert(candidate);
            }
        }
    }

    plan.emptied_nodes = emptied.iter().map(|name| name.to_string()).collect();
    plan
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Node whose memory capacity mirrors its CPU capacity, so the
    /// pre-memory tests below keep their one-dimensional meaning.
    fn node(name: &str, capacity: u64) -> PackNode {
        PackNode {
            name: name.to_string(),
            cpu_capacity: capacity,
            memory_capacity: capacity,
        }
    }

    fn node_mem(name: &str, cpu_capacity: u64, memory_capacity: u64) -> PackNode {
        PackNode {
            name: name.to_string(),
            cpu_capacity,
            memory_capacity,
        }
    }

    /// Pod whose memory request mirrors its CPU request (see `node`).
    fn pod(name: &str, node: &str, request: u64) -> PackPod {
        PackPod {
            name: name.to_string(),
            node: node.to_string(),
            cpu_request: request,
            memory_request: request,
            move_cost: MoveCost::Normal,
            anti_affinity_group: None,
        }
    }

    fn pod_mem(name: &str, node: &str, cpu_request: u64, memory_request: u64) -> PackPod {
        PackPod {
            name: name.to_string(),
            node: node.to_string(),
            cpu_request,
            memory_request,
            move_cost: MoveCost::Normal,
            anti_affinity_group: None,
        }
    }

    fn input(nodes: Vec<PackNode>, pods: Vec<PackPod>) -> PackInput {
        PackInput {
            nodes,
            pods,
            config: PackConfig {
                headroom_percent: 0,
                min_awake_nodes: 1,
            },
        }
    }

    #[test]
    fn empties_least_loaded_node_onto_fuller_one() {
        let plan = plan_packing(&input(
            vec![node("a", 100), node("b", 100), node("c", 100)],
            vec![pod("p1", "a", 60), pod("p2", "b", 30), pod("p3", "c", 10)],
        ));
        // c (10%) empties onto a (fullest target with room: 60+10<=100);
        // then b (30%) no longer fits on a (70+30<=100 actually fits).
        assert_eq!(plan.emptied_nodes, vec!["b", "c"]);
        assert!(plan.blocked_nodes.is_empty());
        assert_eq!(
            plan.moves,
            vec![
                PackMove {
                    pod: "p3".into(),
                    from_node: "c".into(),
                    to_node: "a".into(),
                },
                PackMove {
                    pod: "p2".into(),
                    from_node: "b".into(),
                    to_node: "a".into(),
                },
            ]
        );
    }

    #[test]
    fn already_optimal_placement_yields_zero_moves() {
        // Both Nodes at 60%: neither can take the other's Pod.
        let plan = plan_packing(&input(
            vec![node("a", 100), node("b", 100)],
            vec![pod("p1", "a", 60), pod("p2", "b", 60)],
        ));
        assert!(plan.moves.is_empty());
        assert!(plan.emptied_nodes.is_empty());
        assert_eq!(plan.blocked_nodes.len(), 2);
        assert!(plan
            .blocked_nodes
            .iter()
            .all(|b| b.reason == PackBlockReason::NoTargetCapacity(PackDimension::Cpu)));
    }

    #[test]
    fn immovable_pod_blocks_node_without_half_emptying() {
        let mut stuck = pod("stuck", "b", 10);
        stuck.move_cost = MoveCost::Forbidden;
        let plan = plan_packing(&input(
            vec![node("a", 100), node("b", 100)],
            vec![pod("p1", "a", 50), pod("free", "b", 10), stuck],
        ));
        // b is least loaded and its free Pod would fit on a, but the
        // immovable Pod blocks the whole Node: no move from b at all.
        assert!(plan.moves.iter().all(|m| m.from_node != "b"));
        assert!(!plan.emptied_nodes.contains(&"b".to_string()));
        assert_eq!(
            plan.blocked_nodes
                .iter()
                .find(|b| b.node == "b")
                .map(|b| (b.pod.as_str(), b.reason)),
            Some(("stuck", PackBlockReason::ImmovablePod))
        );
    }

    #[test]
    fn headroom_is_respected_even_when_raw_capacity_fits() {
        let mut inp = input(
            vec![node("a", 100), node("b", 100)],
            vec![pod("p1", "a", 85), pod("p2", "b", 10)],
        );
        inp.config.headroom_percent = 10; // usable = 90; 85+10=95 > 90.
        let plan = plan_packing(&inp);
        assert!(plan.moves.is_empty());
        assert!(plan.emptied_nodes.is_empty());
        // With no headroom the same placement packs.
        inp.config.headroom_percent = 0;
        let plan = plan_packing(&inp);
        assert_eq!(plan.emptied_nodes, vec!["b"]);
    }

    #[test]
    fn anti_affinity_group_is_never_colocated() {
        let mut p1 = pod("p1", "a", 40);
        p1.anti_affinity_group = Some("web".into());
        let mut p2 = pod("p2", "b", 10);
        p2.anti_affinity_group = Some("web".into());
        let plan = plan_packing(&input(vec![node("a", 100), node("b", 100)], vec![p1, p2]));
        assert!(plan.moves.is_empty());
        assert_eq!(
            plan.blocked_nodes
                .iter()
                .find(|b| b.node == "b")
                .map(|b| b.reason),
            Some(PackBlockReason::AntiAffinityConflict)
        );
    }

    #[test]
    fn high_cost_pods_move_last() {
        let mut heavy = pod("heavy", "b", 30);
        heavy.move_cost = MoveCost::High;
        let plan = plan_packing(&input(
            vec![node("a", 100), node("b", 100)],
            vec![pod("p1", "a", 50), heavy, pod("light", "b", 10)],
        ));
        // heavy is bigger, so plain first-fit-decreasing would move it
        // first; the cost tier puts light first.
        let order: Vec<&str> = plan.moves.iter().map(|m| m.pod.as_str()).collect();
        assert_eq!(order, vec!["light", "heavy"]);
        assert_eq!(plan.emptied_nodes, vec!["b"]);
    }

    #[test]
    fn already_empty_node_is_reported_and_never_a_target() {
        let plan = plan_packing(&input(
            vec![node("a", 100), node("b", 100), node("c", 100)],
            vec![pod("p1", "a", 90), pod("p2", "b", 90)],
        ));
        // c is already empty; a/b cannot empty onto each other, and
        // moving onto c would gain nothing.
        assert!(plan.moves.is_empty());
        assert_eq!(plan.emptied_nodes, vec!["c"]);
    }

    #[test]
    fn sole_occupied_node_is_left_alone() {
        let plan = plan_packing(&input(
            vec![node("a", 100), node("b", 100)],
            vec![pod("p1", "a", 10)],
        ));
        assert!(plan.moves.is_empty());
        assert_eq!(plan.emptied_nodes, vec!["b"]);
        assert!(plan.blocked_nodes.is_empty());
    }

    #[test]
    fn node_that_received_a_move_is_not_then_emptied() {
        // c (10%) empties onto r, the fullest target. r (40%) is tried
        // after t, and r's own Pod would fit on t, but the Pod r just
        // received would be left behind: r is a consolidation target
        // now and must stay awake, not be reported empty.
        let mut stuck = pod("stuck", "t", 35);
        stuck.move_cost = MoveCost::Forbidden;
        let plan = plan_packing(&input(
            vec![node("c", 100), node("r", 100), node("t", 100)],
            vec![pod("pc", "c", 10), pod("pr", "r", 40), stuck],
        ));
        assert_eq!(plan.emptied_nodes, vec!["c"]);
        assert_eq!(plan.moves.len(), 1);
        assert_eq!(plan.moves[0].to_node, "r");
    }

    #[test]
    fn min_awake_nodes_floor_is_kept() {
        let mut inp = input(
            vec![node("a", 100), node("b", 100), node("c", 100)],
            vec![pod("p1", "a", 50), pod("p2", "b", 10), pod("p3", "c", 10)],
        );
        inp.config.min_awake_nodes = 2;
        let plan = plan_packing(&inp);
        assert_eq!(plan.emptied_nodes.len(), 1);
    }

    #[test]
    fn pod_on_unknown_node_is_reported_not_planned() {
        let plan = plan_packing(&input(
            vec![node("a", 100), node("b", 100)],
            vec![
                pod("p1", "a", 50),
                pod("ghost", "nowhere", 10),
                pod("p2", "b", 10),
            ],
        ));
        assert_eq!(plan.invalid_pods, vec!["ghost"]);
        assert_eq!(plan.emptied_nodes, vec!["b"]);
    }

    #[test]
    fn capacity_check_is_overflow_safe_at_u64_extremes() {
        // Target a is exactly full at u64::MAX; saturating addition
        // would make MAX + 10 look like MAX and wrongly admit the move.
        let plan = plan_packing(&input(
            vec![node("a", u64::MAX), node("b", 100)],
            vec![pod("p1", "a", u64::MAX), pod("p2", "b", 10)],
        ));
        assert!(plan.moves.is_empty());
        assert!(plan.emptied_nodes.is_empty());
        assert_eq!(
            plan.blocked_nodes
                .iter()
                .find(|b| b.node == "b")
                .map(|b| (b.pod.as_str(), b.reason)),
            Some(("p2", PackBlockReason::NoTargetCapacity(PackDimension::Cpu)))
        );
        // An exact fit at the extreme still packs: (MAX - 10) + 10.
        let plan = plan_packing(&input(
            vec![node("a", u64::MAX), node("b", 100)],
            vec![pod("p1", "a", u64::MAX - 10), pod("p2", "b", 10)],
        ));
        assert_eq!(plan.emptied_nodes, vec!["b"]);
        // A target whose existing Pods already sum past u64::MAX
        // admits nothing more, however small.
        let plan = plan_packing(&input(
            vec![node("a", u64::MAX), node("b", 100)],
            vec![
                pod("p1", "a", u64::MAX),
                pod("p2", "a", 10),
                pod("p3", "b", 1),
            ],
        ));
        assert!(plan.moves.iter().all(|m| m.to_node != "a"));
        assert!(!plan.emptied_nodes.contains(&"b".to_string()));
    }

    #[test]
    fn memory_blocked_node_is_reported_blocked_on_memory() {
        // b is CPU-emptyable onto a (10+10 <= 100 CPU) but a has no
        // memory headroom (90+20 > 100): no moves, b stays awake, and
        // the blocked report names memory and the Pod that stopped it.
        let plan = plan_packing(&input(
            vec![node_mem("a", 100, 100), node_mem("b", 100, 100)],
            vec![pod_mem("p1", "a", 10, 90), pod_mem("p2", "b", 10, 20)],
        ));
        assert!(plan.moves.is_empty());
        assert!(plan.emptied_nodes.is_empty());
        assert_eq!(
            plan.blocked_nodes
                .iter()
                .find(|b| b.node == "b")
                .map(|b| (b.pod.as_str(), b.reason)),
            Some((
                "p2",
                PackBlockReason::NoTargetCapacity(PackDimension::Memory)
            ))
        );
    }

    #[test]
    fn plan_fitting_in_both_dimensions_empties_the_node() {
        // b's Pod fits a in CPU (50+10) and memory (50+40) alike.
        let plan = plan_packing(&input(
            vec![node_mem("a", 100, 100), node_mem("b", 100, 100)],
            vec![pod_mem("p1", "a", 50, 50), pod_mem("p2", "b", 10, 40)],
        ));
        assert_eq!(plan.emptied_nodes, vec!["b"]);
        assert_eq!(plan.moves.len(), 1);
        assert_eq!(plan.moves[0].to_node, "a");
    }

    #[test]
    fn memory_dominant_pod_is_placed_before_cpu_heavier_one() {
        // Dominant-resource share: p_mem (50% memory) outranks p_cpu
        // (30% CPU) even though p_cpu has the larger CPU request, so
        // plain CPU first-fit-decreasing order would differ.
        let plan = plan_packing(&input(
            vec![node_mem("a", 100, 100), node_mem("b", 100, 100)],
            vec![
                pod_mem("p1", "a", 60, 10),
                pod_mem("p_cpu", "b", 30, 0),
                pod_mem("p_mem", "b", 10, 50),
            ],
        ));
        let order: Vec<&str> = plan.moves.iter().map(|m| m.pod.as_str()).collect();
        assert_eq!(order, vec!["p_mem", "p_cpu"]);
        assert_eq!(plan.emptied_nodes, vec!["b"]);
    }

    #[test]
    fn target_over_usable_memory_capacity_receives_nothing() {
        // a is already over its usable memory capacity (95 > 90 with
        // 10% headroom) while its CPU is nearly idle. Even b's
        // zero-memory Pod must not land there.
        let mut inp = input(
            vec![node_mem("a", 100, 100), node_mem("b", 100, 100)],
            vec![pod_mem("p1", "a", 10, 95), pod_mem("p2", "b", 10, 0)],
        );
        inp.config.headroom_percent = 10;
        let plan = plan_packing(&inp);
        assert!(plan.moves.is_empty());
        assert!(plan.emptied_nodes.is_empty());
        assert_eq!(
            plan.blocked_nodes
                .iter()
                .find(|b| b.node == "b")
                .map(|b| b.reason),
            Some(PackBlockReason::NoTargetCapacity(PackDimension::Memory))
        );
    }

    #[test]
    fn deterministic_under_shuffled_input() {
        let nodes = vec![
            node_mem("a", 100, 90),
            node_mem("b", 80, 120),
            node_mem("c", 120, 70),
            node_mem("d", 100, 100),
        ];
        let pods = vec![
            pod_mem("p1", "a", 50, 10),
            pod_mem("p2", "b", 20, 45),
            pod_mem("p3", "c", 30, 20),
            pod_mem("p4", "d", 10, 35),
            pod_mem("p5", "b", 15, 5),
            pod_mem("p6", "c", 25, 15),
        ];
        let base = plan_packing(&input(nodes.clone(), pods.clone()));
        let mut shuffled_nodes = nodes;
        shuffled_nodes.reverse();
        shuffled_nodes.rotate_left(1);
        let mut shuffled_pods = pods;
        shuffled_pods.reverse();
        shuffled_pods.rotate_left(2);
        assert_eq!(base, plan_packing(&input(shuffled_nodes, shuffled_pods)));
    }

    /// Tiny seeded RNG (xorshift64) so the property test needs no
    /// dev-dependency and is reproducible.
    struct Rng(u64);

    impl Rng {
        fn next(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            self.0 = x;
            x
        }

        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
    }

    #[test]
    fn capacity_is_never_exceeded_over_generated_cases() {
        for seed in 1..=200u64 {
            let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
            let headroom = (rng.below(4) * 10) as u32; // 0, 10, 20, 30
            let node_count = 2 + rng.below(5) as usize;
            let nodes: Vec<PackNode> = (0..node_count)
                .map(|i| node_mem(&format!("n{i}"), 50 + rng.below(100), 50 + rng.below(100)))
                .collect();
            // Generate a placement that already respects usable
            // capacity in both dimensions, so any excess after the
            // plan is the planner's.
            let mut remaining: Vec<(u64, u64)> = nodes
                .iter()
                .map(|n| {
                    (
                        usable_capacity(n.cpu_capacity, headroom),
                        usable_capacity(n.memory_capacity, headroom),
                    )
                })
                .collect();
            let mut node_groups: Vec<BTreeSet<String>> =
                (0..node_count).map(|_| BTreeSet::new()).collect();
            let mut pods = Vec::new();
            for i in 0..rng.below(20) {
                let cpu_request = 1 + rng.below(40);
                let memory_request = 1 + rng.below(40);
                let group = if rng.below(3) == 0 {
                    Some(format!("g{}", rng.below(3)))
                } else {
                    None
                };
                let fitting: Vec<usize> = (0..node_count)
                    .filter(|&j| remaining[j].0 >= cpu_request && remaining[j].1 >= memory_request)
                    .filter(|&j| {
                        group
                            .as_ref()
                            .map(|g| !node_groups[j].contains(g))
                            .unwrap_or(true)
                    })
                    .collect();
                if fitting.is_empty() {
                    continue;
                }
                let j = fitting[rng.below(fitting.len() as u64) as usize];
                remaining[j].0 -= cpu_request;
                remaining[j].1 -= memory_request;
                let mut p = pod_mem(
                    &format!("p{i}"),
                    &nodes[j].name,
                    cpu_request,
                    memory_request,
                );
                p.move_cost = match rng.below(5) {
                    0 => MoveCost::Forbidden,
                    1 => MoveCost::High,
                    _ => MoveCost::Normal,
                };
                if let Some(g) = &group {
                    node_groups[j].insert(g.clone());
                }
                p.anti_affinity_group = group;
                pods.push(p);
            }
            let inp = PackInput {
                nodes: nodes.clone(),
                pods: pods.clone(),
                config: PackConfig {
                    headroom_percent: headroom,
                    min_awake_nodes: 1,
                },
            };
            let plan = plan_packing(&inp);

            // Apply the plan and check every invariant on the result.
            let mut placement: BTreeMap<&str, &str> = pods
                .iter()
                .map(|p| (p.name.as_str(), p.node.as_str()))
                .collect();
            let mut moved: BTreeSet<&str> = BTreeSet::new();
            for m in &plan.moves {
                assert_ne!(m.from_node, m.to_node, "seed {seed}: self-move");
                assert_eq!(
                    placement[m.pod.as_str()],
                    m.from_node,
                    "seed {seed}: move from wrong Node"
                );
                assert!(moved.insert(m.pod.as_str()), "seed {seed}: Pod moved twice");
                let cost = pods.iter().find(|p| p.name == m.pod).unwrap().move_cost;
                assert_ne!(cost, MoveCost::Forbidden, "seed {seed}: immovable moved");
                assert!(
                    plan.emptied_nodes.contains(&m.from_node),
                    "seed {seed}: move from Node not emptied (half-emptying)"
                );
                placement.insert(m.pod.as_str(), m.to_node.as_str());
            }
            for n in &nodes {
                let used_cpu: u64 = pods
                    .iter()
                    .filter(|p| placement[p.name.as_str()] == n.name)
                    .map(|p| p.cpu_request)
                    .sum();
                let used_memory: u64 = pods
                    .iter()
                    .filter(|p| placement[p.name.as_str()] == n.name)
                    .map(|p| p.memory_request)
                    .sum();
                assert!(
                    used_cpu <= usable_capacity(n.cpu_capacity, headroom),
                    "seed {seed}: Node {} cpu {used_cpu} over usable {}",
                    n.name,
                    usable_capacity(n.cpu_capacity, headroom)
                );
                assert!(
                    used_memory <= usable_capacity(n.memory_capacity, headroom),
                    "seed {seed}: Node {} memory {used_memory} over usable {}",
                    n.name,
                    usable_capacity(n.memory_capacity, headroom)
                );
                let empty = pods.iter().all(|p| placement[p.name.as_str()] != n.name);
                assert_eq!(
                    empty,
                    plan.emptied_nodes.contains(&n.name),
                    "seed {seed}: emptied report wrong for {}",
                    n.name
                );
                // Anti-affinity: no group twice on one Node. The
                // generated placement respects it, so a violation
                // after the plan is the planner's.
                {
                    let mut seen = BTreeSet::new();
                    for p in pods.iter().filter(|p| placement[p.name.as_str()] == n.name) {
                        if let Some(group) = &p.anti_affinity_group {
                            assert!(
                                seen.insert(group),
                                "seed {seed}: group {group} colocated on {}",
                                n.name
                            );
                        }
                    }
                }
            }
            for blocked in &plan.blocked_nodes {
                assert!(
                    !plan.emptied_nodes.contains(&blocked.node),
                    "seed {seed}: blocked Node also emptied"
                );
            }
        }
    }
}
