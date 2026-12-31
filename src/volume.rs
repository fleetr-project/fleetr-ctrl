//! Volume replica placement and VolumeClaim binding: the sans-IO
//! decision core of the volume controller (fleetr-ctrl#58, child issue 3
//! of `docs/volume-integration.md` in fleetr-volume).
//!
//! [`plan_volumes`] is a pure, deterministic function of the observed
//! [`State`]: it reads Nodes (with leases), Volumes and VolumeClaims and
//! returns plain-data [`VolumeAction`]s. It writes nothing to any store
//! and reports no `status.ready`; replica sync reporting, the data
//! plane, scrub/repair driving and wiring into the fleetr binary are
//! later slices. Until status reporting lands, the `volume_ready`
//! fallback in `reconcile` stays.
//!
//! Placement rules:
//! - A Node is *live* exactly as in `reconcile`: `status.ready` with a
//!   fresh lease (`now_ms < renewed + lease_ttl_ms`). A live Node is
//!   *eligible* for a new replica only if it is also schedulable
//!   (`spec.unschedulable` is false): cordoning a Node stops it
//!   receiving new replicas, and an existing chain member on a live
//!   but cordoned Node is drained off it: when a full replacement
//!   chain of eligible Nodes exists, the chain is replanned without
//!   the cordoned member, so cordoning a Node for maintenance does
//!   not leave a replica parked on it forever. The planner only
//!   writes `spec.nodes`; re-syncing a moved replica onto its new
//!   Node remains data-plane work, exactly as for initial placement.
//!   If no full eligible replacement chain exists (fewer eligible
//!   Nodes than `spec.replicas`, counting the surviving eligible
//!   members), the chain is left as-is and plans no action: a drain
//!   never shortens a chain and never evicts a member into nothing,
//!   and the Volume is not reported unplaced for this reason alone.
//! - A Volume needs placement when `spec.nodes` is unset, has a length
//!   other than `spec.replicas`, repeats a Node, names a Node that
//!   is not live, or (per the drain rule above) sits on a cordoned
//!   Node with a full eligible replacement chain available. A Volume
//!   needing none of these plans no action, so the plan is a fixed
//!   point of itself.
//! - The planned chain has exactly `spec.replicas` distinct eligible
//!   Nodes, never a short chain. Surviving eligible chain members keep their
//!   positions and order (the chain order is the replication order, so
//!   keeping survivors in place avoids re-syncing data that is already
//!   current); if `spec.replicas` shrank below the surviving count, the
//!   earliest survivors are kept. Remaining slots are filled from eligible
//!   Nodes not already in the chain, least loaded first -- load is the
//!   number of chains (already correct and staying put, or planned
//!   earlier in this pass, drains included) naming the Node -- with
//!   the Node name as tie-break. Volumes
//!   are processed in name order, so the same snapshot always yields
//!   the same chains regardless of input order.
//! - If a Volume needs placement for a reason other than a cordon
//!   drain and fewer eligible Nodes than `spec.replicas` exist --
//!   including when only cordoned Nodes could make up the difference
//!   -- (or `spec.replicas` is 0, which fleetr-api validation rejects;
//!   checked defensively), nothing is planned for that Volume and it
//!   is reported in [`VolumePlan::unplaced`] with the live and
//!   eligible counts, never as a short chain.
//!
//! Binding rules:
//! - A claim with `spec.volume_name` set is bound and plans nothing,
//!   even if the named Volume is absent (unbinding is a human decision,
//!   not this controller's).
//! - An unbound claim binds to one unbound Volume (no claim in the
//!   snapshot names it, and no earlier binding in this pass took it)
//!   whose `size_bytes` is at least the claim's and whose `access_mode`
//!   matches the claim's exactly: a `ReadWriteOnce` claim never takes a
//!   `ReadWriteMany` Volume or vice versa, because the modes are
//!   different sharing contracts, not a strength ordering. Among
//!   matching Volumes the smallest sufficient one wins, name as
//!   tie-break, so a large Volume stays free for a large claim. Claims
//!   are processed in name order; two claims in one snapshot therefore
//!   never plan to bind the same Volume, and a claim with no match is
//!   reported in [`VolumePlan::unbound_claims`].
//! - Placement does not gate binding: a claim may bind to a Volume whose
//!   chain is still being placed. Readiness gating for dependents is
//!   `reconcile`'s `volume_ready`, unchanged here.
//!
//! Every action carries the object's `resource_version` from the
//! snapshot as `expected_resource_version`, so the caller applies it
//! with compare-and-swap and a concurrent write loses cleanly instead
//! of being overwritten.

use crate::reconcile::State;
use fleetr_api::types::{Node, Volume, VolumeClaim};
use std::collections::{BTreeMap, BTreeSet};

/// A write the caller should perform against the API server, guarded by
/// compare-and-swap on `expected_resource_version`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VolumeAction {
    /// Set this Volume's `spec.nodes` to `nodes` (the full replica
    /// chain, in replication order).
    PlaceChain {
        volume: String,
        nodes: Vec<String>,
        expected_resource_version: u64,
    },
    /// Set this claim's `spec.volume_name` to `volume`.
    BindClaim {
        claim: String,
        volume: String,
        expected_resource_version: u64,
    },
}

/// A Volume that needs a chain but cannot get a full one from the
/// eligible Nodes in this snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnplacedVolume {
    pub volume: String,
    /// `spec.replicas`: the chain length that was wanted.
    pub replicas: u64,
    /// Distinct live Nodes in the snapshot.
    pub live_nodes: usize,
    /// Distinct live, schedulable Nodes a new replica may be placed
    /// on. `live_nodes - eligible_nodes` is the cordoned count, so a
    /// shortfall caused by cordoning is visible in the counts.
    pub eligible_nodes: usize,
}

/// The result of one [`plan_volumes`] pass. `actions` is ordered:
/// placements by Volume name, then bindings by claim name.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct VolumePlan {
    pub actions: Vec<VolumeAction>,
    /// Volumes needing placement that got none (see module docs), by
    /// Volume name.
    pub unplaced: Vec<UnplacedVolume>,
    /// Unbound claims with no matching unbound Volume, by claim name.
    pub unbound_claims: Vec<String>,
}

fn node_live(s: &State, n: &Node) -> bool {
    n.status.ready
        && s.leases
            .get(&n.metadata.name)
            .is_some_and(|&t| s.now_ms < t.saturating_add(s.lease_ttl_ms))
}

/// Whether `chain` is already a correct placement for `v`: exactly
/// `spec.replicas` distinct live Nodes.
fn chain_correct(v: &Volume, live: &BTreeSet<&str>) -> bool {
    match &v.spec.nodes {
        Some(chain) => {
            chain.len() as u64 == v.spec.replicas
                && !chain.is_empty()
                && chain.iter().all(|n| live.contains(n.as_str()))
                && chain.iter().collect::<BTreeSet<_>>().len() == chain.len()
        }
        None => false,
    }
}

/// Whether this pass plans a (re)placement for `v`. An incorrect
/// chain always needs one (it may still end up unplaced). A correct
/// chain needs one only to drain a cordoned member, and only when a
/// full eligible replacement chain exists: the surviving eligible
/// members plus the eligible Nodes outside the chain must cover
/// every cordoned member, which is exactly
/// `spec.replicas <= eligible.len()`. Otherwise the correct chain
/// stays put and is not reported unplaced.
fn needs_placement(v: &Volume, live: &BTreeSet<&str>, eligible: &BTreeSet<&str>) -> bool {
    if !chain_correct(v, live) {
        return true;
    }
    let has_cordoned_member = v
        .spec
        .nodes
        .as_deref()
        .unwrap_or_default()
        .iter()
        .any(|n| !eligible.contains(n.as_str()));
    has_cordoned_member && v.spec.replicas <= eligible.len() as u64
}

/// Plan Volume replica placement and VolumeClaim binding for one
/// snapshot. See the module docs for the exact rules.
pub fn plan_volumes(s: &State) -> VolumePlan {
    let live: BTreeSet<&str> = s
        .nodes
        .iter()
        .filter(|n| node_live(s, n))
        .map(|n| n.metadata.name.as_str())
        .collect();
    // Eligible for a *new* replica: live and not cordoned. Correctness
    // of an existing chain is judged against `live` alone; a cordoned
    // member makes its chain a drain candidate (see
    // `needs_placement`), not an incorrect one.
    let eligible: BTreeSet<&str> = s
        .nodes
        .iter()
        .filter(|n| node_live(s, n) && !n.spec.unschedulable)
        .map(|n| n.metadata.name.as_str())
        .collect();

    let mut volumes: Vec<&Volume> = s.volumes.iter().collect();
    volumes.sort_by(|a, b| a.metadata.name.cmp(&b.metadata.name));
    let mut claims: Vec<&VolumeClaim> = s.volume_claims.iter().collect();
    claims.sort_by(|a, b| a.metadata.name.cmp(&b.metadata.name));

    let mut plan = VolumePlan::default();

    // Chain load per live Node, for the least-loaded fill rule. Chains
    // staying put count from the start; a chain being (re)planned --
    // including a cordon drain -- counts only once its new chain is
    // decided below, so its survivors are not double-counted and a
    // drain planned earlier in the pass steers later fills.
    let mut load: BTreeMap<&str, usize> = live.iter().map(|&n| (n, 0)).collect();
    for v in &volumes {
        if chain_correct(v, &live) && !needs_placement(v, &live, &eligible) {
            for n in v.spec.nodes.as_deref().unwrap_or_default() {
                *load.entry(n.as_str()).or_default() += 1;
            }
        }
    }

    for v in &volumes {
        if !needs_placement(v, &live, &eligible) {
            continue;
        }
        let wanted = v.spec.replicas;
        if wanted == 0 || wanted > eligible.len() as u64 {
            plan.unplaced.push(UnplacedVolume {
                volume: v.metadata.name.clone(),
                replicas: wanted,
                live_nodes: live.len(),
                eligible_nodes: eligible.len(),
            });
            continue;
        }
        let wanted = wanted as usize;
        // Survivors keep position and order; a repeated, dead or
        // cordoned member drops out of a replanned chain, and a shrunk
        // replica count keeps the earliest survivors.
        let mut chain: Vec<String> = Vec::with_capacity(wanted);
        for n in v.spec.nodes.as_deref().unwrap_or_default() {
            if chain.len() == wanted {
                break;
            }
            if eligible.contains(n.as_str()) && !chain.contains(n) {
                chain.push(n.clone());
            }
        }
        // Fill the rest least-loaded first, name as tie-break.
        while chain.len() < wanted {
            let next = eligible
                .iter()
                .filter(|n| !chain.iter().any(|c| c == *n))
                .min_by(|a, b| load[*a].cmp(&load[*b]).then_with(|| a.cmp(b)))
                .expect("wanted <= eligible.len() checked above");
            chain.push((*next).to_string());
        }
        for n in &chain {
            // Chain members are live, so the key already exists; going
            // through get_mut keeps `load`'s keys borrowed from `live`
            // rather than from `chain`.
            if let Some(count) = load.get_mut(n.as_str()) {
                *count += 1;
            }
        }
        plan.actions.push(VolumeAction::PlaceChain {
            volume: v.metadata.name.clone(),
            nodes: chain,
            expected_resource_version: v.metadata.resource_version,
        });
    }

    // Volumes already bound to some claim, plus bindings planned below.
    let mut taken: BTreeSet<&str> = claims
        .iter()
        .filter_map(|c| c.spec.volume_name.as_deref())
        .collect();
    for c in &claims {
        if c.spec.volume_name.is_some() {
            continue;
        }
        let best = volumes
            .iter()
            .filter(|v| {
                !taken.contains(v.metadata.name.as_str())
                    && v.spec.size_bytes >= c.spec.size_bytes
                    && v.spec.access_mode == c.spec.access_mode
            })
            .min_by(|a, b| {
                a.spec
                    .size_bytes
                    .cmp(&b.spec.size_bytes)
                    .then_with(|| a.metadata.name.cmp(&b.metadata.name))
            });
        match best {
            Some(v) => {
                taken.insert(v.metadata.name.as_str());
                plan.actions.push(VolumeAction::BindClaim {
                    claim: c.metadata.name.clone(),
                    volume: v.metadata.name.clone(),
                    expected_resource_version: c.metadata.resource_version,
                });
            }
            None => plan.unbound_claims.push(c.metadata.name.clone()),
        }
    }

    plan
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleetr_api::types::{
        AccessMode, NodeSpec, NodeStatus, ObjectMeta, VolumeClaimSpec, VolumeSpec, VolumeStatus,
    };

    fn node(name: &str, ready: bool) -> Node {
        Node {
            metadata: ObjectMeta {
                name: name.into(),
                ..Default::default()
            },
            spec: NodeSpec::default(),
            status: NodeStatus {
                ready,
                ..Default::default()
            },
        }
    }

    fn volume(name: &str, replicas: u64, chain: Option<&[&str]>) -> Volume {
        Volume {
            metadata: ObjectMeta {
                name: name.into(),
                resource_version: 7,
                ..Default::default()
            },
            spec: VolumeSpec {
                size_bytes: 100,
                replicas,
                access_mode: AccessMode::ReadWriteOnce,
                nodes: chain.map(|c| c.iter().map(|n| n.to_string()).collect()),
            },
            status: VolumeStatus::default(),
        }
    }

    fn claim(name: &str, size: u64, bound: Option<&str>) -> VolumeClaim {
        VolumeClaim {
            metadata: ObjectMeta {
                name: name.into(),
                resource_version: 9,
                ..Default::default()
            },
            spec: VolumeClaimSpec {
                size_bytes: size,
                access_mode: AccessMode::ReadWriteOnce,
                volume_name: bound.map(Into::into),
            },
        }
    }

    /// Live Nodes `n1..=n<count>` (Ready, lease renewed at now=100).
    fn state(nodes: usize, volumes: Vec<Volume>, claims: Vec<VolumeClaim>) -> State {
        let mut s = State {
            nodes: (1..=nodes).map(|i| node(&format!("n{i}"), true)).collect(),
            volumes,
            volume_claims: claims,
            now_ms: 100,
            lease_ttl_ms: 10,
            ..Default::default()
        };
        for i in 1..=nodes {
            s.leases.insert(format!("n{i}"), 100);
        }
        s
    }

    #[test]
    fn dead_chain_member_replaced_survivors_keep_order() {
        // Chain n2,n1,n3 with n1 dead (not Ready): survivors n2,n3 keep
        // their relative order and the fill appends the only other live
        // Node, instead of re-sorting the whole chain.
        let mut s = state(
            4,
            vec![volume("data", 3, Some(&["n2", "n1", "n3"]))],
            vec![],
        );
        s.nodes[0].status.ready = false;
        let plan = plan_volumes(&s);
        assert_eq!(
            plan.actions,
            [VolumeAction::PlaceChain {
                volume: "data".into(),
                nodes: vec!["n2".into(), "n3".into(), "n4".into()],
                expected_resource_version: 7,
            }]
        );
        assert!(plan.unplaced.is_empty());
    }

    #[test]
    fn expired_lease_member_is_replaced_and_unset_chain_is_placed() {
        // n2's lease is stale at now=100 (renewed 0, ttl 10), so it is
        // not live even though Ready; the unset chain of "fresh" is
        // placed on the two live Nodes.
        let mut s = state(
            3,
            vec![
                volume("data", 2, Some(&["n1", "n2"])),
                volume("fresh", 2, None),
            ],
            vec![],
        );
        s.leases.insert("n2".into(), 0);
        let plan = plan_volumes(&s);
        assert_eq!(
            plan.actions,
            [
                VolumeAction::PlaceChain {
                    volume: "data".into(),
                    nodes: vec!["n1".into(), "n3".into()],
                    expected_resource_version: 7,
                },
                // Least-loaded fill: n1 and n3 already carry "data", so
                // both slots still land there (only live Nodes), in
                // name order.
                VolumeAction::PlaceChain {
                    volume: "fresh".into(),
                    nodes: vec!["n1".into(), "n3".into()],
                    expected_resource_version: 7,
                },
            ]
        );
    }

    #[test]
    fn insufficient_live_nodes_plans_no_chain_and_says_so() {
        // 2 live Nodes cannot hold 3 replicas: no short chain is
        // planned, and the Volume is reported unplaced with the counts.
        let s = state(2, vec![volume("data", 3, None)], vec![]);
        let plan = plan_volumes(&s);
        assert_eq!(plan.actions, []);
        assert_eq!(
            plan.unplaced,
            [UnplacedVolume {
                volume: "data".into(),
                replicas: 3,
                live_nodes: 2,
                eligible_nodes: 2,
            }]
        );
    }

    #[test]
    fn fill_spreads_across_nodes_and_is_input_order_independent() {
        // Two unset Volumes in one pass: the second spreads to the
        // Nodes the first did not take. Reversing the input order
        // yields the identical plan.
        let vols = vec![volume("a", 2, None), volume("b", 2, None)];
        let plan = plan_volumes(&state(4, vols.clone(), vec![]));
        assert_eq!(
            plan.actions,
            [
                VolumeAction::PlaceChain {
                    volume: "a".into(),
                    nodes: vec!["n1".into(), "n2".into()],
                    expected_resource_version: 7,
                },
                VolumeAction::PlaceChain {
                    volume: "b".into(),
                    nodes: vec!["n3".into(), "n4".into()],
                    expected_resource_version: 7,
                },
            ]
        );
        let mut reversed = vols;
        reversed.reverse();
        let mut s = state(4, reversed, vec![]);
        s.nodes.reverse();
        assert_eq!(plan_volumes(&s), plan);
    }

    #[test]
    fn two_claims_compete_for_one_volume_only_one_binds() {
        // One matching Volume, two unbound claims: the first by name
        // binds (carrying its resourceVersion for the caller's CAS),
        // the second is reported unbound. A double-bind would plan two
        // BindClaim actions naming "data".
        let s = state(
            1,
            vec![volume("data", 1, Some(&["n1"]))],
            vec![claim("c1", 50, None), claim("c2", 50, None)],
        );
        let plan = plan_volumes(&s);
        assert_eq!(
            plan.actions,
            [VolumeAction::BindClaim {
                claim: "c1".into(),
                volume: "data".into(),
                expected_resource_version: 9,
            }]
        );
        assert_eq!(plan.unbound_claims, ["c2"]);
    }

    #[test]
    fn binding_matches_size_and_access_mode_and_prefers_smallest_fit() {
        // "big" and "exact" both satisfy c1; the smallest sufficient
        // Volume wins. "many" is big enough but ReadWriteMany, which a
        // ReadWriteOnce claim never takes; c2 is larger than every
        // ReadWriteOnce Volume and stays unbound.
        let mut many = volume("many", 1, Some(&["n1"]));
        many.spec.size_bytes = 1_000;
        many.spec.access_mode = AccessMode::ReadWriteMany;
        let mut big = volume("big", 1, Some(&["n1"]));
        big.spec.size_bytes = 500;
        let s = state(
            1,
            vec![many, big, volume("exact", 1, Some(&["n1"]))],
            vec![claim("c1", 100, None), claim("c2", 600, None)],
        );
        let plan = plan_volumes(&s);
        assert_eq!(
            plan.actions,
            [VolumeAction::BindClaim {
                claim: "c1".into(),
                volume: "exact".into(),
                expected_resource_version: 9,
            }]
        );
        assert_eq!(plan.unbound_claims, ["c2"]);
    }

    #[test]
    fn bound_claim_and_correctly_placed_volume_plan_nothing() {
        // Idempotent fixed point: applying a plan and re-planning the
        // result yields no actions. The already-bound claim also keeps
        // "data" taken, so the second claim cannot steal it.
        let s = state(
            3,
            vec![volume("data", 2, Some(&["n2", "n1"]))],
            vec![claim("c1", 50, Some("data")), claim("c2", 50, None)],
        );
        let plan = plan_volumes(&s);
        assert_eq!(plan.actions, []);
        assert!(plan.unplaced.is_empty());
        assert_eq!(plan.unbound_claims, ["c2"]);

        // And a plan applied to an unplaced/unbound snapshot converges:
        // feed the planned chain and binding back in, expect silence.
        let s = state(
            3,
            vec![volume("data", 2, None)],
            vec![claim("c1", 50, None)],
        );
        let plan = plan_volumes(&s);
        assert_eq!(plan.actions.len(), 2);
        let mut applied = s;
        for a in &plan.actions {
            match a {
                VolumeAction::PlaceChain { nodes, .. } => {
                    applied.volumes[0].spec.nodes = Some(nodes.clone());
                }
                VolumeAction::BindClaim { volume, .. } => {
                    applied.volume_claims[0].spec.volume_name = Some(volume.clone());
                }
            }
        }
        assert_eq!(plan_volumes(&applied), VolumePlan::default());
    }

    #[test]
    fn new_placement_skips_a_cordoned_node() {
        // n1 is live but cordoned: an unset chain is placed on the
        // schedulable Nodes only. Ignoring `unschedulable` would pick
        // n1 first (least loaded, name tie-break).
        let mut s = state(3, vec![volume("data", 2, None)], vec![]);
        s.nodes[0].spec.unschedulable = true;
        let plan = plan_volumes(&s);
        assert_eq!(
            plan.actions,
            [VolumeAction::PlaceChain {
                volume: "data".into(),
                nodes: vec!["n2".into(), "n3".into()],
                expected_resource_version: 7,
            }]
        );
        assert!(plan.unplaced.is_empty());
    }

    #[test]
    fn cordoned_chain_member_drains_to_an_eligible_replacement() {
        // Chain n2,n1,n3 with n1 cordoned and n4/n5 eligible outside
        // the chain: survivors n2,n3 keep their relative order and the
        // slot is filled least-loaded first -- "other" already loads
        // n4, so the drain lands on n5, not on n4 (name tie-break) and
        // not back on cordoned n1. Leaving the chain parked on n1
        // would plan no action for "data" at all.
        let mut s = state(
            5,
            vec![
                volume("data", 3, Some(&["n2", "n1", "n3"])),
                volume("other", 1, Some(&["n4"])),
            ],
            vec![],
        );
        s.nodes[0].spec.unschedulable = true;
        let plan = plan_volumes(&s);
        assert_eq!(
            plan.actions,
            [VolumeAction::PlaceChain {
                volume: "data".into(),
                nodes: vec!["n2".into(), "n3".into(), "n5".into()],
                expected_resource_version: 7,
            }]
        );
        assert!(plan.unplaced.is_empty());

        // Fixed point: applying the drain and re-planning is silent.
        let mut applied = s;
        applied.volumes[0].spec.nodes = Some(vec!["n2".into(), "n3".into(), "n5".into()]);
        assert_eq!(plan_volumes(&applied), VolumePlan::default());
    }

    #[test]
    fn cordoned_chain_without_a_full_replacement_is_untouched() {
        // No eligible Node outside the chain: n1 cordoned, n2 the only
        // eligible Node, so draining would shorten the chain. It is
        // left as-is, with no action and no unplaced report.
        let mut s = state(2, vec![volume("data", 2, Some(&["n1", "n2"]))], vec![]);
        s.nodes[0].spec.unschedulable = true;
        assert_eq!(plan_volumes(&s), VolumePlan::default());

        // Partial replacement is not enough either: both members are
        // cordoned and only n3 is eligible, so one slot could move but
        // the other would have nowhere to go. A planner that drains
        // whenever any replacement exists would report this unplaced
        // (or plan a short chain) instead of leaving it alone.
        let mut s = state(3, vec![volume("data", 2, Some(&["n1", "n2"]))], vec![]);
        s.nodes[0].spec.unschedulable = true;
        s.nodes[1].spec.unschedulable = true;
        assert_eq!(plan_volumes(&s), VolumePlan::default());
    }

    #[test]
    fn two_drains_in_one_pass_respect_load_and_converge() {
        // Both chains sit on cordoned n1. "a" (name order first)
        // drains onto n2, the least-loaded eligible Node by name
        // tie-break; that planned drain loads n2, so "b" drains onto
        // n3 instead of also taking n2. Ignoring the earlier drain in
        // the load accounting would put both on n2.
        let mut s = state(
            5,
            vec![
                volume("a", 2, Some(&["n1", "n4"])),
                volume("b", 2, Some(&["n1", "n5"])),
            ],
            vec![],
        );
        s.nodes[0].spec.unschedulable = true;
        let plan = plan_volumes(&s);
        assert_eq!(
            plan.actions,
            [
                VolumeAction::PlaceChain {
                    volume: "a".into(),
                    nodes: vec!["n4".into(), "n2".into()],
                    expected_resource_version: 7,
                },
                VolumeAction::PlaceChain {
                    volume: "b".into(),
                    nodes: vec!["n5".into(), "n3".into()],
                    expected_resource_version: 7,
                },
            ]
        );
        assert!(plan.unplaced.is_empty());

        // Fixed point under competition: applying both drains and
        // re-planning yields no further action for either Volume.
        let mut applied = s;
        applied.volumes[0].spec.nodes = Some(vec!["n4".into(), "n2".into()]);
        applied.volumes[1].spec.nodes = Some(vec!["n5".into(), "n3".into()]);
        assert_eq!(plan_volumes(&applied), VolumePlan::default());
    }

    #[test]
    fn placement_only_cordoned_nodes_could_satisfy_is_unplaced() {
        // 3 live Nodes but only n1 schedulable, so 2 replicas cannot
        // be placed without a cordoned Node: no short chain, and the
        // counts show the cordoning shortfall (3 live, 1 eligible).
        // Ignoring `unschedulable` would place the chain instead.
        let mut s = state(3, vec![volume("data", 2, None)], vec![]);
        s.nodes[1].spec.unschedulable = true;
        s.nodes[2].spec.unschedulable = true;
        let plan = plan_volumes(&s);
        assert_eq!(plan.actions, []);
        assert_eq!(
            plan.unplaced,
            [UnplacedVolume {
                volume: "data".into(),
                replicas: 2,
                live_nodes: 3,
                eligible_nodes: 1,
            }]
        );
    }

    #[test]
    fn replanned_chain_drops_a_cordoned_survivor() {
        // The chain needs placement (2 members, 3 replicas) and one
        // member sits on cordoned n1: the replanned chain is built
        // only from eligible Nodes, keeping survivor n2 in place.
        let mut s = state(4, vec![volume("data", 3, Some(&["n1", "n2"]))], vec![]);
        s.nodes[0].spec.unschedulable = true;
        let plan = plan_volumes(&s);
        assert_eq!(
            plan.actions,
            [VolumeAction::PlaceChain {
                volume: "data".into(),
                nodes: vec!["n2".into(), "n3".into(), "n4".into()],
                expected_resource_version: 7,
            }]
        );
        assert!(plan.unplaced.is_empty());
    }
}
