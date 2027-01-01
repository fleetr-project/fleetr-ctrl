//! Volume replica placement and VolumeClaim binding: the sans-IO
//! decision core of the volume controller (fleetr-ctrl#58, child issue 3
//! of `docs/volume-integration.md` in fleetr-volume).
//!
//! [`plan_volumes`] is a pure, deterministic function of the observed
//! [`State`]: it reads Nodes (with leases), Volumes and VolumeClaims and
//! returns plain-data [`VolumeAction`]s. It writes nothing to any store
//! and reports no `status.ready`. [`plan_volume_status`] is the
//! companion decision core that derives that status from replica
//! reports (fleetr-ctrl#70); the data plane, scrub/repair driving and
//! wiring into the fleetr binary are later slices. Until the
//! integration binary actually writes this status for every Volume,
//! the `volume_ready` fallback in `reconcile` stays: removing it
//! before then would park dependents of a Volume whose status nobody
//! has reported yet.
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
//! Status rules ([`plan_volume_status`]):
//! - The input is one plain-data [`VolumeReplicaReport`] per replica
//!   the caller observed. It mirrors the fields fleetr-volume can
//!   report (chain `Replica::is_faulted` / `is_verifying`, the scrub
//!   `ReplicaReport`'s generation and corrupt-extent count) without
//!   depending on fleetr-volume: this crate must not grow that edge
//!   for three fields, and the caller maps its Node ids to Node
//!   names. `state` reuses fleetr-api's `ReplicaSyncState`, so the
//!   report and the stored status speak the same vocabulary:
//!   faulted/diverged is `Diverged`, still verifying is
//!   `CatchingUp`, otherwise `InSync`.
//! - For each Volume, `status.replicas` has one entry per chain
//!   member, in chain order, copied from that member's report. A
//!   chain member with no report gets a `CatchingUp` entry at
//!   generation 0: a missing report never counts as in sync, but the
//!   other members are still reported. A report naming a Node outside
//!   the chain (for example a replaced member still reporting) or a
//!   Volume not in the snapshot is ignored. Duplicate reports for one
//!   member resolve to the worst of them (`Diverged` over
//!   `CatchingUp` over `InSync`, then more corrupt extents, then the
//!   lower generation), so the plan is deterministic regardless of
//!   report input order and never assumes sync from one of two
//!   disagreeing reports.
//! - `status.ready` holds exactly when the chain is fully placed
//!   (set, non-empty, exactly `spec.replicas` distinct Nodes), every
//!   chain Node is live (cordoned-but-live still counts: cordoning
//!   steers placement, it does not make a synced replica unready),
//!   and every member reported `InSync` with no corrupt extents at
//!   the chain generation -- the highest generation any chain member
//!   reported, so a member still behind the newest write blocks
//!   readiness even if it calls itself `InSync`. A Volume without a
//!   fully placed chain is never ready; its entries still mirror
//!   whatever chain is set (none when unset), so a stale `ready`
//!   left over from an earlier chain is planned away instead of
//!   lingering.
//! - An action is emitted only when the computed status differs
//!   from the stored one, so planning over its own output plans
//!   nothing and the caller does not write every pass. Volumes are
//!   processed in name order.
//!
//! Every action carries the object's `resource_version` from the
//! snapshot as `expected_resource_version`, so the caller applies it
//! with compare-and-swap and a concurrent write loses cleanly instead
//! of being overwritten.

use crate::reconcile::State;
use fleetr_api::types::{
    Node, ReplicaSyncState, Volume, VolumeClaim, VolumeReplicaStatus, VolumeStatus,
};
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

/// What the caller observed about one Volume replica, as plain data.
/// Mirrors fleetr-volume's reportable fields without depending on
/// that crate (see the module docs): `state` is `Diverged` for a
/// faulted replica, `CatchingUp` while it is still verifying, and
/// `InSync` otherwise; `generation` and `corrupt_extents` are the
/// scrub report's store generation and CRC-failure count.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeReplicaReport {
    /// Name of the Volume this replica belongs to.
    pub volume: String,
    /// Name of the Node holding the replica.
    pub node: String,
    pub state: ReplicaSyncState,
    /// Store generation (write sequence number) the replica had
    /// applied when observed.
    pub generation: u64,
    /// Extents whose CRC failed verification in the last scrub.
    pub corrupt_extents: u64,
}

/// A Volume status write the caller should perform, guarded by
/// compare-and-swap on `expected_resource_version` like
/// [`VolumeAction`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VolumeStatusAction {
    pub volume: String,
    /// The full computed status, replacing the stored one.
    pub status: VolumeStatus,
    pub expected_resource_version: u64,
}

/// How far a report is from claiming sync, worst first, for resolving
/// duplicate reports about one chain member.
fn report_severity(r: &VolumeReplicaReport) -> (u8, u64, std::cmp::Reverse<u64>) {
    let state = match r.state {
        ReplicaSyncState::Diverged => 2,
        ReplicaSyncState::CatchingUp => 1,
        ReplicaSyncState::InSync => 0,
    };
    (state, r.corrupt_extents, std::cmp::Reverse(r.generation))
}

/// Derive every Volume's `status.ready` and `status.replicas` from
/// replica reports. See the module docs for the exact rules.
pub fn plan_volume_status(s: &State, reports: &[VolumeReplicaReport]) -> Vec<VolumeStatusAction> {
    let live: BTreeSet<&str> = s
        .nodes
        .iter()
        .filter(|n| node_live(s, n))
        .map(|n| n.metadata.name.as_str())
        .collect();

    // Worst report per (volume, node); reports for Volumes or Nodes
    // outside a chain are simply never looked up below.
    let mut by_member: BTreeMap<(&str, &str), &VolumeReplicaReport> = BTreeMap::new();
    for r in reports {
        let key = (r.volume.as_str(), r.node.as_str());
        match by_member.get(&key) {
            Some(prev) if report_severity(prev) >= report_severity(r) => {}
            _ => {
                by_member.insert(key, r);
            }
        }
    }

    let mut volumes: Vec<&Volume> = s.volumes.iter().collect();
    volumes.sort_by(|a, b| a.metadata.name.cmp(&b.metadata.name));

    let mut actions = Vec::new();
    for v in volumes {
        let chain: &[String] = v.spec.nodes.as_deref().unwrap_or_default();
        let member_reports: Vec<Option<&VolumeReplicaReport>> = chain
            .iter()
            .map(|n| {
                by_member
                    .get(&(v.metadata.name.as_str(), n.as_str()))
                    .copied()
            })
            .collect();
        let replicas: Vec<VolumeReplicaStatus> = chain
            .iter()
            .zip(&member_reports)
            .map(|(node, report)| match report {
                Some(r) => VolumeReplicaStatus {
                    node: node.clone(),
                    state: r.state,
                    generation: r.generation,
                    corrupt_extents: r.corrupt_extents,
                },
                // No report: never assume sync.
                None => VolumeReplicaStatus {
                    node: node.clone(),
                    ..Default::default()
                },
            })
            .collect();
        let chain_generation = member_reports
            .iter()
            .filter_map(|r| r.map(|r| r.generation))
            .max();
        let fully_placed = !chain.is_empty()
            && chain.len() as u64 == v.spec.replicas
            && chain.iter().collect::<BTreeSet<_>>().len() == chain.len();
        let ready = fully_placed
            && chain.iter().all(|n| live.contains(n.as_str()))
            && member_reports.iter().all(|r| {
                r.is_some_and(|r| {
                    r.state == ReplicaSyncState::InSync
                        && r.corrupt_extents == 0
                        && Some(r.generation) == chain_generation
                })
            });
        let status = VolumeStatus { ready, replicas };
        if status != v.status {
            actions.push(VolumeStatusAction {
                volume: v.metadata.name.clone(),
                status,
                expected_resource_version: v.metadata.resource_version,
            });
        }
    }
    actions
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleetr_api::types::{
        AccessMode, NodeSpec, NodeStatus, ObjectMeta, ReplicaSyncState, VolumeClaimSpec,
        VolumeSpec, VolumeStatus,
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

    fn report(node: &str, state: ReplicaSyncState, generation: u64) -> VolumeReplicaReport {
        VolumeReplicaReport {
            volume: "data".into(),
            node: node.into(),
            state,
            generation,
            corrupt_extents: 0,
        }
    }

    fn in_sync(node: &str, generation: u64) -> VolumeReplicaReport {
        report(node, ReplicaSyncState::InSync, generation)
    }

    fn entry(node: &str, state: ReplicaSyncState, generation: u64) -> VolumeReplicaStatus {
        VolumeReplicaStatus {
            node: node.into(),
            state,
            generation,
            corrupt_extents: 0,
        }
    }

    #[test]
    fn status_ready_only_when_every_replica_in_sync_at_chain_generation() {
        // Chain order is n2,n1 and reports arrive n1 first: entries
        // follow the chain, and ready needs both members InSync at
        // the same (chain) generation with no corruption.
        let s = state(2, vec![volume("data", 2, Some(&["n2", "n1"]))], vec![]);
        let reports = [in_sync("n1", 5), in_sync("n2", 5)];
        assert_eq!(
            plan_volume_status(&s, &reports),
            [VolumeStatusAction {
                volume: "data".into(),
                status: VolumeStatus {
                    ready: true,
                    replicas: vec![
                        entry("n2", ReplicaSyncState::InSync, 5),
                        entry("n1", ReplicaSyncState::InSync, 5),
                    ],
                },
                expected_resource_version: 7,
            }]
        );
    }

    #[test]
    fn lagging_faulted_missing_corrupt_or_dead_member_blocks_ready() {
        // Each defect alone blocks ready while the healthy member is
        // still reported InSync. Assuming sync for a missing report,
        // ignoring generation lag, or trusting reports over Node
        // liveness would each flip one case to ready.
        let base = || state(2, vec![volume("data", 2, Some(&["n1", "n2"]))], vec![]);
        let mut corrupt = in_sync("n2", 5);
        corrupt.corrupt_extents = 3;
        let cases: Vec<(State, Vec<VolumeReplicaReport>, VolumeReplicaStatus)> = vec![
            (
                base(),
                vec![
                    in_sync("n1", 5),
                    report("n2", ReplicaSyncState::CatchingUp, 5),
                ],
                entry("n2", ReplicaSyncState::CatchingUp, 5),
            ),
            (
                base(),
                vec![
                    in_sync("n1", 5),
                    report("n2", ReplicaSyncState::Diverged, 5),
                ],
                entry("n2", ReplicaSyncState::Diverged, 5),
            ),
            // Missing report for n2: CatchingUp at generation 0.
            (
                base(),
                vec![in_sync("n1", 5)],
                entry("n2", ReplicaSyncState::CatchingUp, 0),
            ),
            // InSync but behind the chain generation (n1 is at 5).
            (
                base(),
                vec![in_sync("n1", 5), in_sync("n2", 4)],
                entry("n2", ReplicaSyncState::InSync, 4),
            ),
            (
                base(),
                vec![in_sync("n1", 5), corrupt],
                VolumeReplicaStatus {
                    corrupt_extents: 3,
                    ..entry("n2", ReplicaSyncState::InSync, 5)
                },
            ),
        ];
        for (s, reports, n2_entry) in cases {
            let actions = plan_volume_status(&s, &reports);
            assert_eq!(actions.len(), 1);
            assert!(!actions[0].status.ready, "{reports:?}");
            assert_eq!(
                actions[0].status.replicas,
                [entry("n1", ReplicaSyncState::InSync, 5), n2_entry]
            );
        }
        // Both report InSync, but n2 is dead (not Ready): not ready.
        let mut s = base();
        s.nodes[1].status.ready = false;
        let actions = plan_volume_status(&s, &[in_sync("n1", 5), in_sync("n2", 5)]);
        assert_eq!(actions.len(), 1);
        assert!(!actions[0].status.ready);
        assert_eq!(actions[0].status.replicas.len(), 2);
    }

    #[test]
    fn stale_report_from_replaced_member_is_ignored() {
        // n3 was replaced by n2 in the chain but still reports,
        // diverged and far ahead; a report for an unknown Volume is
        // present too. Neither may block or enter the status: taking
        // the chain generation over all reports would make n1/n2 lag.
        let s = state(3, vec![volume("data", 2, Some(&["n1", "n2"]))], vec![]);
        let mut unknown = report("n1", ReplicaSyncState::Diverged, 99);
        unknown.volume = "gone".into();
        let reports = [
            report("n3", ReplicaSyncState::Diverged, 99),
            unknown,
            in_sync("n2", 5),
            in_sync("n1", 5),
        ];
        let actions = plan_volume_status(&s, &reports);
        assert_eq!(actions.len(), 1);
        assert!(actions[0].status.ready);
        assert_eq!(
            actions[0].status.replicas,
            [
                entry("n1", ReplicaSyncState::InSync, 5),
                entry("n2", ReplicaSyncState::InSync, 5),
            ]
        );
    }

    #[test]
    fn matching_status_plans_nothing_and_plan_is_a_fixed_point() {
        // Stored status already equals the computed one: no write.
        // Applying a planned status and re-planning is likewise
        // silent, so the caller does not write every pass.
        let reports = [in_sync("n1", 5), in_sync("n2", 5)];
        let mut v = volume("data", 2, Some(&["n1", "n2"]));
        v.status = VolumeStatus {
            ready: true,
            replicas: vec![
                entry("n1", ReplicaSyncState::InSync, 5),
                entry("n2", ReplicaSyncState::InSync, 5),
            ],
        };
        let s = state(2, vec![v], vec![]);
        assert_eq!(plan_volume_status(&s, &reports), []);

        let s = state(2, vec![volume("data", 2, Some(&["n1", "n2"]))], vec![]);
        let actions = plan_volume_status(&s, &reports);
        assert_eq!(actions.len(), 1);
        let mut applied = s;
        applied.volumes[0].status = actions[0].status.clone();
        assert_eq!(plan_volume_status(&applied, &reports), []);
    }

    #[test]
    fn status_plan_is_report_order_independent_and_duplicates_take_worst() {
        // Two Volumes (input reversed) and duplicate reports for
        // data/n2 disagreeing InSync vs Diverged: the worst report
        // wins in either input order, actions come out by Volume
        // name, and reversing every input changes nothing.
        let mut other_n1 = in_sync("n1", 2);
        other_n1.volume = "aaa".into();
        let reports = vec![
            in_sync("n1", 5),
            in_sync("n2", 5),
            report("n2", ReplicaSyncState::Diverged, 5),
            other_n1,
        ];
        let s = state(
            2,
            vec![
                volume("data", 2, Some(&["n1", "n2"])),
                volume("aaa", 1, Some(&["n1"])),
            ],
            vec![],
        );
        let actions = plan_volume_status(&s, &reports);
        assert_eq!(actions.len(), 2);
        assert_eq!(actions[0].volume, "aaa");
        assert!(actions[0].status.ready);
        assert_eq!(actions[1].volume, "data");
        assert!(!actions[1].status.ready);
        assert_eq!(
            actions[1].status.replicas[1],
            entry("n2", ReplicaSyncState::Diverged, 5)
        );

        let mut reversed_reports = reports;
        reversed_reports.reverse();
        let mut reversed = s;
        reversed.volumes.reverse();
        reversed.nodes.reverse();
        assert_eq!(plan_volume_status(&reversed, &reversed_reports), actions);
    }

    #[test]
    fn unplaced_volume_is_never_ready_and_stale_ready_is_cleared() {
        // Chain unset but a stale ready status lingers: the plan
        // clears it. A partially placed chain (1 of 2) reporting
        // InSync is likewise not ready, with the one member reported.
        let mut v = volume("data", 2, None);
        v.status = VolumeStatus {
            ready: true,
            replicas: vec![entry("n1", ReplicaSyncState::InSync, 5)],
        };
        let s = state(2, vec![v], vec![]);
        assert_eq!(
            plan_volume_status(&s, &[in_sync("n1", 5)]),
            [VolumeStatusAction {
                volume: "data".into(),
                status: VolumeStatus::default(),
                expected_resource_version: 7,
            }]
        );

        let s = state(2, vec![volume("data", 2, Some(&["n1"]))], vec![]);
        let actions = plan_volume_status(&s, &[in_sync("n1", 5)]);
        assert_eq!(actions.len(), 1);
        assert!(!actions[0].status.ready);
        assert_eq!(
            actions[0].status.replicas,
            [entry("n1", ReplicaSyncState::InSync, 5)]
        );
    }
}
