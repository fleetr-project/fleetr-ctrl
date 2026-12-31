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
//!   fresh lease (`now_ms < renewed + lease_ttl_ms`). `unschedulable`
//!   is not consulted in this slice (shortcut: cordoning a Node does not
//!   yet move or block replicas; revisit when the data plane can drain
//!   a replica, which is when placement must react to it).
//! - A Volume needs placement when `spec.nodes` is unset, has a length
//!   other than `spec.replicas`, repeats a Node, or names a Node that
//!   is not live. A correctly placed Volume plans no action, so the
//!   plan is a fixed point of itself.
//! - The planned chain has exactly `spec.replicas` distinct live Nodes,
//!   never a short chain. Surviving current chain members keep their
//!   positions and order (the chain order is the replication order, so
//!   keeping survivors in place avoids re-syncing data that is already
//!   current); if `spec.replicas` shrank below the surviving count, the
//!   earliest survivors are kept. Remaining slots are filled from live
//!   Nodes not already in the chain, least loaded first -- load is the
//!   number of chains (already correct, or planned earlier in this
//!   pass) naming the Node -- with the Node name as tie-break. Volumes
//!   are processed in name order, so the same snapshot always yields
//!   the same chains regardless of input order.
//! - If fewer live Nodes than `spec.replicas` exist (or `spec.replicas`
//!   is 0, which fleetr-api validation rejects; checked defensively),
//!   nothing is planned for that Volume and it is reported in
//!   [`VolumePlan::unplaced`] with the counts, never as a short chain.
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

/// A Volume that needs a chain but cannot get a full one from the live
/// Nodes in this snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnplacedVolume {
    pub volume: String,
    /// `spec.replicas`: the chain length that was wanted.
    pub replicas: u64,
    /// Distinct live Nodes available to place on.
    pub live_nodes: usize,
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

/// Plan Volume replica placement and VolumeClaim binding for one
/// snapshot. See the module docs for the exact rules.
pub fn plan_volumes(s: &State) -> VolumePlan {
    let live: BTreeSet<&str> = s
        .nodes
        .iter()
        .filter(|n| node_live(s, n))
        .map(|n| n.metadata.name.as_str())
        .collect();

    let mut volumes: Vec<&Volume> = s.volumes.iter().collect();
    volumes.sort_by(|a, b| a.metadata.name.cmp(&b.metadata.name));
    let mut claims: Vec<&VolumeClaim> = s.volume_claims.iter().collect();
    claims.sort_by(|a, b| a.metadata.name.cmp(&b.metadata.name));

    let mut plan = VolumePlan::default();

    // Chain load per live Node, for the least-loaded fill rule. Correct
    // chains count from the start; planned chains are added as they are
    // decided, so two Volumes placed in one pass spread apart.
    let mut load: BTreeMap<&str, usize> = live.iter().map(|&n| (n, 0)).collect();
    for v in &volumes {
        if chain_correct(v, &live) {
            for n in v.spec.nodes.as_deref().unwrap_or_default() {
                *load.entry(n.as_str()).or_default() += 1;
            }
        }
    }

    for v in &volumes {
        if chain_correct(v, &live) {
            continue;
        }
        let wanted = v.spec.replicas;
        if wanted == 0 || wanted > live.len() as u64 {
            plan.unplaced.push(UnplacedVolume {
                volume: v.metadata.name.clone(),
                replicas: wanted,
                live_nodes: live.len(),
            });
            continue;
        }
        let wanted = wanted as usize;
        // Survivors keep position and order; a repeated or dead member
        // drops out, and a shrunk replica count keeps the earliest
        // survivors.
        let mut chain: Vec<String> = Vec::with_capacity(wanted);
        for n in v.spec.nodes.as_deref().unwrap_or_default() {
            if chain.len() == wanted {
                break;
            }
            if live.contains(n.as_str()) && !chain.contains(n) {
                chain.push(n.clone());
            }
        }
        // Fill the rest least-loaded first, name as tie-break.
        while chain.len() < wanted {
            let next = live
                .iter()
                .filter(|n| !chain.iter().any(|c| c == *n))
                .min_by(|a, b| load[*a].cmp(&load[*b]).then_with(|| a.cmp(b)))
                .expect("wanted <= live.len() checked above");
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
}
