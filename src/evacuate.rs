//! Automatic live evacuation: the sans-IO decision core (fleetr-ctrl#35).
//!
//! [`plan_evacuation`] is a pure function of the observed Node conditions,
//! Pod placement, an explicit [`EvacuateState`] the caller persists, and
//! `now_ms`. It scores each Node's risk from explicit signals only
//! (disk-error condition, memory-pressure condition, lease delay), latches
//! Nodes whose score crosses the evacuate threshold, and emits an ordered
//! pre-drain plan: which Pods to move off which Nodes first. It performs
//! no migration itself; wiring into the server loop and the actual Pod
//! moves (fleetr-migrate) are follow-up work.
//!
//! Hysteresis: a Node starts evacuating at `evacuate_threshold` but stays
//! latched until its score falls below the lower `clear_threshold`, so a
//! condition flapping around one threshold does not alternate
//! evacuate/cancel every tick. The latch lives in [`EvacuateState`], an
//! explicit input/output value, never in a global, so the caller can
//! persist it across restarts.
//!
//! Persistence: latching additionally requires the score to stay at or
//! above `evacuate_threshold` for `persistence_ticks` consecutive
//! ticks (fleetr-ctrl#74). The fleetr-sim sweep (fleetr-sim#14) measured
//! the planner without it: coincident transient disk-error and
//! memory-pressure signals (each true on 10% of ticks, fresh lease, no
//! sustained failure) score 80 on a single tick and false-evacuated in
//! 500/500 seeds over 600 one-second ticks. With the default of 3 ticks
//! the seeded equivalent in this crate's tests latches in at most a
//! handful of those seeds, and a sustained disk-error failure with
//! lease renewals stopped latches within 2 ticks of the score crossing
//! the threshold. Hypothesis: real transient signals coincide often
//! enough for this to matter; verification is replaying the sweep
//! against recorded Node-condition traces once evacuation is wired
//! into the server loop.
//!
//! Concurrency cap: at most `max_concurrent_nodes` latched Nodes drain at
//! once (highest risk first, then name order). The rest are reported as
//! deferred and stay latched, so a deferred Node whose score later drops
//! into the hysteresis band is not forgotten.
//!
//! Blocked Pods are reported with a reason instead of being silently
//! dropped or planned: a Pod with no owning Deployment has no controller
//! to recreate it elsewhere, and at least one Ready replica of each
//! Deployment stays unmoved per tick, so the last Ready replica not
//! already planned to move must wait until a replacement is Ready
//! (moving it would take the Deployment to zero Ready Pods). That holds
//! even when every Ready replica sits on a draining Node: all but one
//! may move, the remaining one is blocked.
//!
//! The default weights and thresholds in [`EvacuateConfig`] are a
//! hypothesis: they are unverified without real load. Verification is the
//! fault-injection simulator measuring detection delay and the
//! false-evacuation rate (docs/PLAN.md in fleetr), which is out of scope
//! for this slice.

use std::collections::{BTreeMap, BTreeSet};

/// Risk weights, thresholds and the concurrency cap.
///
/// Invariant the caller should keep: `clear_threshold < evacuate_threshold`
/// (that gap is the hysteresis band). If it is violated the band is empty
/// and latching degenerates to the single evacuate threshold rather than
/// latching forever.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EvacuateConfig {
    /// Points for a disk-error condition.
    pub disk_error_weight: u32,
    /// Points for a memory-pressure condition.
    pub memory_pressure_weight: u32,
    /// Points per started second the Node lease is overdue.
    pub lease_delay_weight_per_second: u32,
    /// Cap on the lease-delay component, so a long-dead lease alone
    /// cannot outweigh every other signal combined. A Node with no lease
    /// record at all scores this full cap.
    pub lease_delay_weight_cap: u32,
    /// A lease renewed at `t` is fresh while `now_ms < t + lease_ttl_ms`;
    /// only the overdue part scores.
    pub lease_ttl_ms: u64,
    /// Score at or above which a Node starts evacuating.
    pub evacuate_threshold: u32,
    /// A latched Node stops evacuating once its score falls below this.
    pub clear_threshold: u32,
    /// At most this many Nodes drain at once.
    pub max_concurrent_nodes: usize,
    /// Consecutive ticks at or above `evacuate_threshold` required
    /// before a Node latches, so one tick of coincident transient
    /// signals does not start a drain. Values below 1 behave as 1
    /// (latch on the first tick over the threshold).
    pub persistence_ticks: u32,
}

impl Default for EvacuateConfig {
    /// Hypothesis defaults (see the module docs): disk errors alone
    /// (50) or memory pressure alone (30) do not evacuate, but either
    /// combined with the other, or disk errors plus a lease 10 s overdue,
    /// crosses 70. The band down to 40 keeps a Node latched while any
    /// one serious signal persists.
    fn default() -> Self {
        Self {
            disk_error_weight: 50,
            memory_pressure_weight: 30,
            lease_delay_weight_per_second: 2,
            lease_delay_weight_cap: 40,
            lease_ttl_ms: 10_000,
            evacuate_threshold: 70,
            clear_threshold: 40,
            max_concurrent_nodes: 1,
            persistence_ticks: 3,
        }
    }
}

/// The explicit signals observed for one Node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NodeRiskInput {
    pub name: String,
    pub disk_error: bool,
    pub memory_pressure: bool,
    /// Last lease renewal on the caller's clock (ms); `None` when the
    /// Node has no lease record.
    pub lease_last_renewed_ms: Option<u64>,
}

/// Where one Pod runs, and what would recreate it elsewhere.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PodPlacement {
    pub name: String,
    pub node: String,
    /// Owning Deployment name; `None` for a standalone Pod.
    pub owner_deployment: Option<String>,
    pub ready: bool,
}

/// Hysteresis state the caller persists between ticks: the Nodes whose
/// evacuation is latched (started, not yet cleared), plus the
/// consecutive over-threshold tick count for Nodes not yet latched.
/// Deferred Nodes (latched but beyond the concurrency cap) are
/// included in `latched`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EvacuateState {
    pub latched: BTreeSet<String>,
    /// Consecutive ticks at or above the evacuate threshold, per
    /// unlatched Node. A tick below the threshold, latching, or the
    /// Node vanishing removes the entry.
    pub pending_ticks: BTreeMap<String, u32>,
}

/// Everything one planning tick observes.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EvacuateInput {
    pub nodes: Vec<NodeRiskInput>,
    pub pods: Vec<PodPlacement>,
    pub state: EvacuateState,
    pub now_ms: u64,
}

/// One Pod to move off a draining Node, in plan order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PodMove {
    pub pod: String,
    pub from_node: String,
    /// The Node's risk score this tick, so the caller can log why.
    pub risk_score: u32,
}

/// Why a Pod on a draining Node must not move yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BlockedReason {
    /// No owning Deployment would recreate the Pod elsewhere.
    NoOwner,
    /// The last Ready replica of its Deployment not already planned to
    /// move this tick; moving it too would take the Deployment to zero
    /// Ready Pods.
    SoleReadyReplica,
}

/// A Pod on a draining Node that is reported, not planned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockedPod {
    pub pod: String,
    pub node: String,
    pub reason: BlockedReason,
}

/// The pre-drain plan for one tick.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct EvacuationPlan {
    /// Pods to move, ordered by Node risk (highest first), then Node
    /// name, then Pod name.
    pub moves: Vec<PodMove>,
    /// Pods on draining Nodes that must not move, same ordering.
    pub blocked: Vec<BlockedPod>,
    /// Nodes draining this tick (latched and within the cap), in the
    /// same risk order as `moves`.
    pub draining_nodes: Vec<String>,
    /// Latched Nodes beyond the concurrency cap, in risk order. Their
    /// Pods are neither planned nor blocked this tick.
    pub deferred_nodes: Vec<String>,
    /// Persist this and pass it back next tick.
    pub next_state: EvacuateState,
}

/// Score one Node from its explicit signals. Saturating, so extreme
/// weights cannot wrap.
pub fn risk_score(node: &NodeRiskInput, config: &EvacuateConfig, now_ms: u64) -> u32 {
    let mut score = 0u32;
    if node.disk_error {
        score = score.saturating_add(config.disk_error_weight);
    }
    if node.memory_pressure {
        score = score.saturating_add(config.memory_pressure_weight);
    }
    let lease_points = match node.lease_last_renewed_ms {
        None => config.lease_delay_weight_cap,
        Some(renewed) => {
            let overdue_ms = now_ms.saturating_sub(renewed.saturating_add(config.lease_ttl_ms));
            let overdue_seconds = overdue_ms.div_ceil(1000);
            let points =
                overdue_seconds.saturating_mul(u64::from(config.lease_delay_weight_per_second));
            u32::try_from(points).unwrap_or(u32::MAX)
        }
    };
    score.saturating_add(lease_points.min(config.lease_delay_weight_cap))
}

/// Compute one tick of the evacuation plan. Deterministic: the same
/// input (in any order) yields the identical plan.
pub fn plan_evacuation(input: &EvacuateInput, config: &EvacuateConfig) -> EvacuationPlan {
    // Collapse duplicate Node names to their highest score, so a caller
    // reporting a Node twice cannot double-count it against the cap.
    let mut scores: BTreeMap<&str, u32> = BTreeMap::new();
    for node in &input.nodes {
        let score = risk_score(node, config, input.now_ms);
        let entry = scores.entry(node.name.as_str()).or_insert(score);
        *entry = (*entry).max(score);
    }

    // Latch transition: start only after `persistence_ticks`
    // consecutive ticks at or above the evacuate threshold, clear only
    // below the clear threshold. Nodes absent from the input are gone
    // and drop out of the state.
    let clear = config.clear_threshold.min(config.evacuate_threshold);
    let persistence = config.persistence_ticks.max(1);
    let mut pending_ticks: BTreeMap<String, u32> = BTreeMap::new();
    let mut latched: Vec<(&str, u32)> = Vec::new();
    for (name, score) in &scores {
        let was_latched = input.state.latched.contains(*name);
        if was_latched && *score >= clear {
            latched.push((name, *score));
        } else if *score >= config.evacuate_threshold {
            let count = input
                .state
                .pending_ticks
                .get(*name)
                .copied()
                .unwrap_or(0)
                .saturating_add(1);
            if count >= persistence {
                latched.push((name, *score));
            } else {
                pending_ticks.insert(name.to_string(), count);
            }
        }
        // Below the evacuate threshold (and not latched): any pending
        // count resets, so transients must be consecutive to latch.
    }
    // Highest risk first, then stable name order.
    latched.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));

    let (draining, deferred) = latched.split_at(latched.len().min(config.max_concurrent_nodes));

    // Ready replicas per Deployment, across all Nodes: the sole-Ready
    // test must see replacements already running elsewhere.
    let mut ready_replicas: BTreeMap<&str, usize> = BTreeMap::new();
    for pod in &input.pods {
        if pod.ready {
            if let Some(owner) = &pod.owner_deployment {
                *ready_replicas.entry(owner.as_str()).or_insert(0) += 1;
            }
        }
    }

    let mut plan = EvacuationPlan {
        draining_nodes: draining.iter().map(|(name, _)| name.to_string()).collect(),
        deferred_nodes: deferred.iter().map(|(name, _)| name.to_string()).collect(),
        next_state: EvacuateState {
            latched: latched.iter().map(|(name, _)| name.to_string()).collect(),
            pending_ticks,
        },
        ..EvacuationPlan::default()
    };

    // Ready replicas already planned to move, per Deployment. The
    // blocked rule must account for them, not just the cluster-wide
    // count: when every Ready replica sits on a draining Node, moving
    // all of them would still take the Deployment to zero Ready Pods,
    // so the last unmoved one is blocked instead.
    let mut ready_moves_planned: BTreeMap<&str, usize> = BTreeMap::new();
    for (node, score) in draining {
        let mut pods: Vec<&PodPlacement> = input.pods.iter().filter(|p| p.node == *node).collect();
        pods.sort_by(|a, b| a.name.cmp(&b.name));
        for pod in pods {
            let blocked = match &pod.owner_deployment {
                None => Some(BlockedReason::NoOwner),
                Some(owner)
                    if pod.ready
                        && ready_moves_planned
                            .get(owner.as_str())
                            .copied()
                            .unwrap_or(0)
                            + 1
                            >= ready_replicas.get(owner.as_str()).copied().unwrap_or(0) =>
                {
                    Some(BlockedReason::SoleReadyReplica)
                }
                Some(_) => None,
            };
            match blocked {
                Some(reason) => plan.blocked.push(BlockedPod {
                    pod: pod.name.clone(),
                    node: node.to_string(),
                    reason,
                }),
                None => {
                    if pod.ready {
                        if let Some(owner) = &pod.owner_deployment {
                            *ready_moves_planned.entry(owner.as_str()).or_insert(0) += 1;
                        }
                    }
                    plan.moves.push(PodMove {
                        pod: pod.name.clone(),
                        from_node: node.to_string(),
                        risk_score: *score,
                    });
                }
            }
        }
    }
    plan
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(name: &str, disk_error: bool, memory_pressure: bool) -> NodeRiskInput {
        NodeRiskInput {
            name: name.to_string(),
            disk_error,
            memory_pressure,
            // Fresh lease at now_ms = 0 with the default TTL.
            lease_last_renewed_ms: Some(0),
        }
    }

    fn pod(name: &str, node: &str, owner: Option<&str>, ready: bool) -> PodPlacement {
        PodPlacement {
            name: name.to_string(),
            node: node.to_string(),
            owner_deployment: owner.map(str::to_string),
            ready,
        }
    }

    /// Default config with persistence disabled, for tests about
    /// latching/hysteresis/caps rather than the persistence rule.
    fn immediate() -> EvacuateConfig {
        EvacuateConfig {
            persistence_ticks: 1,
            ..EvacuateConfig::default()
        }
    }

    fn input(nodes: Vec<NodeRiskInput>, pods: Vec<PodPlacement>) -> EvacuateInput {
        EvacuateInput {
            nodes,
            pods,
            state: EvacuateState::default(),
            now_ms: 0,
        }
    }

    #[test]
    fn below_threshold_node_yields_empty_plan() {
        // Disk error alone scores 50, below the 70 threshold.
        let plan = plan_evacuation(
            &input(
                vec![node("n1", true, false)],
                vec![pod("p1", "n1", Some("web"), true)],
            ),
            &EvacuateConfig::default(),
        );
        assert_eq!(plan, EvacuationPlan::default());
    }

    #[test]
    fn flapping_condition_does_not_alternate_evacuate_and_cancel() {
        let config = immediate();
        let pods = vec![
            pod("p1", "n1", Some("web"), true),
            pod("p2", "n2", Some("web"), true),
        ];
        // Tick 1: disk + memory = 80, evacuation starts.
        let mut state = EvacuateState::default();
        let tick = |disk: bool, memory: bool, state: EvacuateState| {
            let mut inp = input(
                vec![node("n1", disk, memory), node("n2", false, false)],
                pods.clone(),
            );
            inp.state = state;
            plan_evacuation(&inp, &config)
        };
        let plan = tick(true, true, state);
        assert_eq!(plan.draining_nodes, ["n1"]);
        state = plan.next_state;
        // Tick 2: memory pressure clears, score 50 is inside the
        // hysteresis band (40..70): still draining, not cancelled.
        let plan = tick(true, false, state);
        assert_eq!(plan.draining_nodes, ["n1"]);
        assert_eq!(plan.moves.len(), 1);
        state = plan.next_state;
        // Tick 3: memory pressure returns. Still one continuous drain,
        // never an evacuate/cancel alternation.
        let plan = tick(true, true, state);
        assert_eq!(plan.draining_nodes, ["n1"]);
        state = plan.next_state;
        // Tick 4: both signals clear, score 0 < clear threshold: unlatch.
        let plan = tick(false, false, state);
        assert!(plan.draining_nodes.is_empty());
        assert!(plan.next_state.latched.is_empty());
        // Tick 5: disk error alone (50) does not restart evacuation;
        // without hysteresis memory it is below the start threshold.
        let plan = tick(true, false, plan.next_state);
        assert!(plan.draining_nodes.is_empty());
    }

    #[test]
    fn concurrency_cap_defers_lower_risk_nodes_but_keeps_them_latched() {
        let config = EvacuateConfig {
            max_concurrent_nodes: 2,
            ..immediate()
        };
        let mut stale = node("n3", true, true);
        stale.lease_last_renewed_ms = None; // +40 cap: highest risk.
        let plan = plan_evacuation(
            &input(
                vec![node("n1", true, true), node("n2", true, true), stale],
                vec![
                    pod("p1", "n1", Some("a"), true),
                    pod("p1b", "n2", Some("a"), true),
                    pod("p2", "n2", Some("b"), true),
                    pod("p2b", "n1", Some("b"), true),
                    pod("p3", "n3", Some("c"), true),
                    pod("p3b", "n1", Some("c"), true),
                ],
            ),
            &config,
        );
        // Highest risk first, then name order; the cap admits two.
        assert_eq!(plan.draining_nodes, ["n3", "n1"]);
        assert_eq!(plan.deferred_nodes, ["n2"]);
        assert!(plan.moves.iter().all(|m| m.from_node != "n2"));
        // The deferred Node stays latched for the next tick.
        assert_eq!(
            plan.next_state.latched,
            BTreeSet::from(["n1".to_string(), "n2".to_string(), "n3".to_string()])
        );
    }

    #[test]
    fn blocked_pods_are_reported_not_planned() {
        let plan = plan_evacuation(
            &input(
                vec![node("n1", true, true), node("n2", false, false)],
                vec![
                    // Sole Ready replica of "solo": blocked.
                    pod("solo-0", "n1", Some("solo"), true),
                    // Standalone: blocked.
                    pod("debug", "n1", None, true),
                    // One of two Ready replicas: moves.
                    pod("web-0", "n1", Some("web"), true),
                    pod("web-1", "n2", Some("web"), true),
                    // Not Ready, so it serves nothing: moves even though
                    // it is its Deployment's only Pod.
                    pod("job-0", "n1", Some("job"), false),
                ],
            ),
            &immediate(),
        );
        let moved: Vec<&str> = plan.moves.iter().map(|m| m.pod.as_str()).collect();
        assert_eq!(moved, ["job-0", "web-0"]);
        assert_eq!(
            plan.blocked,
            [
                BlockedPod {
                    pod: "debug".to_string(),
                    node: "n1".to_string(),
                    reason: BlockedReason::NoOwner,
                },
                BlockedPod {
                    pod: "solo-0".to_string(),
                    node: "n1".to_string(),
                    reason: BlockedReason::SoleReadyReplica,
                },
            ]
        );
    }

    #[test]
    fn plan_never_moves_every_ready_replica_of_a_deployment() {
        let config = EvacuateConfig {
            max_concurrent_nodes: 2,
            ..immediate()
        };
        // Both Ready replicas of "web" sit on draining Nodes: moving
        // both would take "web" to zero Ready Pods, so in the
        // deterministic order the first moves and the last unmoved
        // Ready replica is blocked.
        let plan = plan_evacuation(
            &input(
                vec![node("n1", true, true), node("n2", true, true)],
                vec![
                    pod("web-0", "n1", Some("web"), true),
                    pod("web-1", "n2", Some("web"), true),
                ],
            ),
            &config,
        );
        let moved: Vec<&str> = plan.moves.iter().map(|m| m.pod.as_str()).collect();
        assert_eq!(moved, ["web-0"]);
        assert_eq!(
            plan.blocked,
            [BlockedPod {
                pod: "web-1".to_string(),
                node: "n2".to_string(),
                reason: BlockedReason::SoleReadyReplica,
            }]
        );
        // Same protection when all Ready replicas share one draining
        // Node, and with three replicas all but one may move.
        let plan = plan_evacuation(
            &input(
                vec![node("n1", true, true)],
                vec![
                    pod("web-0", "n1", Some("web"), true),
                    pod("web-1", "n1", Some("web"), true),
                    pod("web-2", "n1", Some("web"), true),
                ],
            ),
            &immediate(),
        );
        let moved: Vec<&str> = plan.moves.iter().map(|m| m.pod.as_str()).collect();
        assert_eq!(moved, ["web-0", "web-1"]);
        let blocked: Vec<&str> = plan.blocked.iter().map(|b| b.pod.as_str()).collect();
        assert_eq!(blocked, ["web-2"]);
    }

    #[test]
    fn same_input_twice_and_shuffled_yields_identical_plan() {
        let config = EvacuateConfig {
            max_concurrent_nodes: 2,
            ..immediate()
        };
        let nodes = vec![
            node("n2", true, true),
            node("n1", true, true),
            node("n3", false, false),
        ];
        let pods = vec![
            pod("b-0", "n2", Some("b"), true),
            pod("a-0", "n1", Some("a"), true),
            pod("a-1", "n3", Some("a"), true),
            pod("b-1", "n3", Some("b"), true),
        ];
        let first = plan_evacuation(&input(nodes.clone(), pods.clone()), &config);
        let second = plan_evacuation(&input(nodes, pods), &config);
        assert_eq!(first, second);
        let mut shuffled_nodes = vec![
            node("n3", false, false),
            node("n1", true, true),
            node("n2", true, true),
        ];
        shuffled_nodes.reverse();
        let shuffled_pods = vec![
            pod("b-1", "n3", Some("b"), true),
            pod("a-1", "n3", Some("a"), true),
            pod("a-0", "n1", Some("a"), true),
            pod("b-0", "n2", Some("b"), true),
        ];
        let shuffled = plan_evacuation(&input(shuffled_nodes, shuffled_pods), &config);
        assert_eq!(first, shuffled);
        // Equal risk: name order decides, Pods follow their Node.
        assert_eq!(first.draining_nodes, ["n1", "n2"]);
        let moved: Vec<&str> = first.moves.iter().map(|m| m.pod.as_str()).collect();
        assert_eq!(moved, ["a-0", "b-0"]);
    }

    #[test]
    fn lease_delay_scores_only_the_overdue_part_and_is_capped() {
        let config = EvacuateConfig::default();
        let mut n = node("n1", false, false);
        // Fresh lease: renewed 5 s ago, TTL 10 s.
        n.lease_last_renewed_ms = Some(0);
        assert_eq!(risk_score(&n, &config, 5_000), 0);
        // 10 s overdue: 10 * 2 points.
        assert_eq!(risk_score(&n, &config, 20_000), 20);
        // A started second counts: 1 ms overdue is already 2 points.
        assert_eq!(risk_score(&n, &config, 10_001), 2);
        // Arbitrarily overdue still caps at 40.
        assert_eq!(risk_score(&n, &config, u64::MAX), 40);
        // No lease record scores the cap, and a renewal timestamp in
        // the future (clock skew) scores nothing.
        n.lease_last_renewed_ms = None;
        assert_eq!(risk_score(&n, &config, 0), 40);
        n.lease_last_renewed_ms = Some(1_000_000);
        assert_eq!(risk_score(&n, &config, 0), 0);
    }

    #[test]
    fn deferred_node_in_hysteresis_band_is_not_forgotten() {
        let config = EvacuateConfig {
            max_concurrent_nodes: 1,
            ..immediate()
        };
        // Both Nodes latch; n1 drains, n2 defers.
        let plan = plan_evacuation(
            &input(vec![node("n1", true, true), node("n2", true, true)], vec![]),
            &config,
        );
        assert_eq!(plan.deferred_nodes, ["n2"]);
        // Next tick n1 is healthy and n2 dropped into the band (50).
        // n2 was latched, so it now drains instead of being forgotten.
        let mut inp = input(
            vec![node("n1", false, false), node("n2", true, false)],
            vec![],
        );
        inp.state = plan.next_state;
        let plan = plan_evacuation(&inp, &config);
        assert_eq!(plan.draining_nodes, ["n2"]);
    }

    #[test]
    fn coincident_transients_must_persist_to_latch() {
        let config = EvacuateConfig::default();
        assert_eq!(config.persistence_ticks, 3);
        let tick = |disk: bool, memory: bool, state: EvacuateState| {
            let mut inp = input(vec![node("n1", disk, memory)], vec![]);
            inp.state = state;
            plan_evacuation(&inp, &config)
        };
        // One tick of disk + memory (80) does not latch.
        let plan = tick(true, true, EvacuateState::default());
        assert!(plan.draining_nodes.is_empty());
        assert_eq!(plan.next_state.pending_ticks.get("n1"), Some(&1));
        // A quiet tick resets the count: transients must be consecutive.
        let plan = tick(false, false, plan.next_state);
        assert!(plan.next_state.pending_ticks.is_empty());
        // Two consecutive ticks still do not latch; the third does.
        let plan = tick(true, true, plan.next_state);
        let plan = tick(true, true, plan.next_state);
        assert!(plan.draining_nodes.is_empty());
        assert_eq!(plan.next_state.pending_ticks.get("n1"), Some(&2));
        let plan = tick(true, true, plan.next_state);
        assert_eq!(plan.draining_nodes, ["n1"]);
        assert!(plan.next_state.pending_ticks.is_empty());
        // persistence_ticks below 1 latches immediately.
        let config = EvacuateConfig {
            persistence_ticks: 0,
            ..EvacuateConfig::default()
        };
        let plan = plan_evacuation(&input(vec![node("n1", true, true)], vec![]), &config);
        assert_eq!(plan.draining_nodes, ["n1"]);
    }

    /// Seeded equivalent of the fleetr-sim#14 sweep (500 seeds x 600
    /// one-second ticks): coincident transients must no longer latch
    /// in (nearly) every seed, and a sustained failure must latch
    /// within a stated bound after crossing the threshold.
    #[test]
    fn seeded_sweep_coincident_transients_rarely_latch() {
        let config = EvacuateConfig::default();
        // xorshift64*, deterministic across runs and platforms.
        let rng = |state: &mut u64| {
            let mut x = *state;
            x ^= x >> 12;
            x ^= x << 25;
            x ^= x >> 27;
            *state = x;
            x.wrapping_mul(0x2545_F491_4F6C_DD1D)
        };
        let mut latched_seeds = 0;
        for seed in 1..=500u64 {
            let mut state = seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
            let mut evac_state = EvacuateState::default();
            let mut latched = false;
            for tick in 0..600u64 {
                // Disk-error and memory-pressure each true on 10% of
                // ticks, independently; lease always fresh.
                let disk = rng(&mut state) % 10 == 0;
                let memory = rng(&mut state) % 10 == 0;
                let mut n = node("n1", disk, memory);
                n.lease_last_renewed_ms = Some(tick * 1000);
                let mut inp = input(vec![n], vec![]);
                inp.state = evac_state;
                inp.now_ms = tick * 1000;
                let plan = plan_evacuation(&inp, &config);
                latched |= !plan.next_state.latched.is_empty();
                evac_state = plan.next_state;
            }
            latched_seeds += u32::from(latched);
        }
        // Without persistence this was 500/500 (fleetr-sim#14). Three
        // consecutive coincident ticks at 1% per tick expect well
        // under 1 seed in 500; allow a wide margin for the bound.
        assert!(
            latched_seeds <= 5,
            "coincident transients latched in {latched_seeds}/500 seeds"
        );

        // Sustained disk error, lease renewals stopped at t=0: the
        // score crosses 70 once the lease is over 9 s overdue
        // (tick 20 at 1 s ticks), and persistence adds exactly
        // persistence_ticks - 1 ticks, so latching by tick 22.
        let mut evac_state = EvacuateState::default();
        let mut latch_tick = None;
        for tick in 0..60u64 {
            let mut inp = input(vec![node("n1", true, false)], vec![]);
            inp.state = evac_state;
            inp.now_ms = tick * 1000;
            let plan = plan_evacuation(&inp, &config);
            if latch_tick.is_none() && !plan.next_state.latched.is_empty() {
                latch_tick = Some(tick);
            }
            evac_state = plan.next_state;
        }
        assert_eq!(latch_tick, Some(22));
    }

    #[test]
    fn vanished_node_drops_out_of_state() {
        let mut inp = input(vec![node("n1", false, false)], vec![]);
        inp.state.latched.insert("gone".to_string());
        let plan = plan_evacuation(&inp, &EvacuateConfig::default());
        assert!(plan.next_state.latched.is_empty());
    }
}
