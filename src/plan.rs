//! Dry-run planning: what would the controllers do if a change were applied?
//!
//! [`plan`] takes the observed [`State`] (read by the caller at some store
//! revision) and the proposed objects by shared reference. It has no store
//! handle and works on a private copy, so it cannot write: the read-only view
//! is enforced by the signature. It applies the proposal in memory, then runs
//! [`reconcile`] and [`fleetr_sched::schedule_with_volumes`] to a fixed
//! point and diffs the result against the input.

use crate::reconcile::{reconcile_with_analysis, Action, State};
use fleetr_api::types::{Deployment, Node, Pod, PodPhase};
use std::collections::{BTreeMap, BTreeSet};

/// Objects a change would create or replace, matched by name within a kind.
/// An existing object keeps its status: apply writes metadata and spec only.
#[derive(Debug, Clone, Default)]
pub struct Proposed {
    pub deployments: Vec<Deployment>,
    pub pods: Vec<Pod>,
    pub nodes: Vec<Node>,
}

/// A Pod of a Deployment replaced on a different Node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Move {
    pub deleted: String,
    pub from: String,
    pub created: String,
    /// `None` when the replacement fits on no Node.
    pub to: Option<String>,
}

/// Result of a dry run. Lists are sorted by Pod name. A name may appear in
/// both `created` and `deleted` when a replacement Pod reuses the name an
/// original Pod freed during a rollout.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Plan {
    /// New Pods and the Node they would be bound to (`None`: unschedulable).
    pub created: Vec<(String, Option<String>)>,
    pub deleted: Vec<String>,
    /// Existing Pods whose Node would change (`None` -> some Node on bind).
    pub bound: Vec<(String, String)>,
    /// Deleted bound Pods paired with their Deployment's replacement, by name order.
    pub rescheduled: Vec<Move>,
    /// Nodes that would be marked NotReady.
    pub nodes_not_ready: Vec<String>,
    /// Deployments whose rollout analysis would roll them back to the
    /// previous template (reconcile rule 9).
    pub rolled_back: Vec<String>,
    /// False when the passes did not settle within the input-sized bound
    /// (see `max_passes`).
    pub converged: bool,
}

impl Plan {
    /// Number of Pods moved from one Node to another.
    pub fn moved(&self) -> usize {
        self.rescheduled.len()
    }

    pub fn is_empty(&self) -> bool {
        self.created.is_empty()
            && self.deleted.is_empty()
            && self.bound.is_empty()
            && self.nodes_not_ready.is_empty()
    }
}

/// Upper bound on reconcile + schedule passes, derived from the input size.
///
/// Planning iterates until a pass is quiet (no actions, no binds); this cap
/// only stops a pathological plan that never settles, which then reports
/// `converged = false`. A rolling update replaces one Pod per few passes
/// (create the surge Pod, bind it, delete an old Pod), and a scale-up binds
/// every new Pod in one pass, so a bound linear in the object count — Pods
/// present plus replicas desired, Deployments and Nodes — with a small
/// constant for the fixed steps (lease expiry, status writes, the final
/// quiet pass) is comfortably above what a healthy plan needs at any size.
fn max_passes(s: &State) -> usize {
    let desired: usize = s
        .deployments
        .iter()
        .map(|d| d.spec.replicas.max(0) as usize)
        .fold(0usize, usize::saturating_add);
    let objects = s
        .pods
        .len()
        .saturating_add(desired)
        .saturating_add(s.deployments.len())
        .saturating_add(s.nodes.len());
    16usize.saturating_add(objects.saturating_mul(4))
}

pub fn plan(current: &State, proposed: &Proposed) -> Plan {
    let mut s = current.clone();
    for d in &proposed.deployments {
        upsert(
            &mut s.deployments,
            d,
            |d| &d.metadata.name,
            |n, o| n.status = o.status.clone(),
        );
    }
    for p in &proposed.pods {
        upsert(
            &mut s.pods,
            p,
            |p| &p.metadata.name,
            |n, o| {
                n.status = o.status.clone();
                // An unset nodeName keeps the server-set binding (apply contract,
                // fleetr-project/fleetr-ctl#3); an explicit one overwrites it.
                if n.spec.node_name.is_none() {
                    n.spec.node_name = o.spec.node_name.clone();
                }
            },
        );
    }
    for n in &proposed.nodes {
        upsert(
            &mut s.nodes,
            n,
            |n| &n.metadata.name,
            |n, o| n.status = o.status.clone(),
        );
    }

    // Track Pod identity through the passes, not just final names: a
    // replacement that reuses a freed <deployment>-<n> name is both a
    // deletion (of the original) and a creation, which a by-name diff of
    // before/after would hide. Names are unique at any moment, so each
    // live name is either an original Pod or a newly created one.
    let mut alive_original: BTreeSet<String> = current
        .pods
        .iter()
        .map(|p| p.metadata.name.clone())
        .collect();
    let mut created_alive: BTreeSet<String> = proposed
        .pods
        .iter()
        .map(|p| p.metadata.name.clone())
        .filter(|n| !alive_original.contains(n))
        .collect();
    let mut deleted_original: Vec<Pod> = Vec::new();

    let mut out = Plan::default();
    // Replacement Pods created during a rollout. Dry run assumes they start and
    // turn Ready as soon as they are bound, so later rollout steps show up in
    // the plan instead of parking after the first surge Pod.
    let mut replacements: Vec<String> = Vec::new();
    for _ in 0..max_passes(&s) {
        // Persist the analysis states across passes, as a real caller
        // must, so a decided rollback is emitted exactly once.
        let (actions, next_analysis) = reconcile_with_analysis(&s);
        for (name, state) in next_analysis {
            if let Some(input) = s.analysis.get_mut(&name) {
                input.state = state;
            }
        }
        // Locality-aware, like the real scheduler pass: a dry run must not
        // preview a bind the Volume replica locality scoring would not pick.
        let binds =
            fleetr_sched::schedule_with_volumes(&s.nodes, &s.pods, &s.volumes, &s.volume_claims);
        if actions.is_empty() && binds.is_empty() {
            out.converged = true;
            break;
        }
        // Apply reconcile first; binds computed above may name Pods it deleted
        // or Nodes it marked, so schedule again next pass instead of using them.
        if !actions.is_empty() {
            for a in actions {
                match a {
                    Action::MarkNodeNotReady { node } => {
                        s.nodes
                            .iter_mut()
                            .filter(|n| n.metadata.name == node)
                            .for_each(|n| n.status.ready = false);
                        out.nodes_not_ready.push(node);
                    }
                    Action::DeletePod { name } => {
                        if alive_original.remove(&name) {
                            if let Some(p) = s.pods.iter().find(|p| p.metadata.name == name) {
                                deleted_original.push(p.clone());
                            }
                        } else {
                            // A Pod created during the plan and deleted again
                            // never net-existed; drop it from created. If it
                            // reused an original's name, that deletion is
                            // already recorded above.
                            created_alive.remove(&name);
                        }
                        s.pods.retain(|p| p.metadata.name != name)
                    }
                    Action::CreatePod(p) => {
                        if s.owner(&p).is_some_and(|d| s.rolling_out(d)) {
                            replacements.push(p.metadata.name.clone());
                        }
                        created_alive.insert(p.metadata.name.clone());
                        s.pods.push(p)
                    }
                    Action::UpdateDeploymentStatus { name, status } => s
                        .deployments
                        .iter_mut()
                        .filter(|d| d.metadata.name == name)
                        .for_each(|d| d.status = status.clone()),
                    Action::RollbackDeployment { name, template, .. } => {
                        s.deployments
                            .iter_mut()
                            .filter(|d| d.metadata.name == name)
                            .for_each(|d| d.spec.template = template.clone());
                        out.rolled_back.push(name);
                    }
                }
            }
            continue;
        }
        for b in binds {
            if let Some(p) = s.pods.iter_mut().find(|p| p.metadata.name == b.pod) {
                p.spec.node_name = Some(b.node);
                if replacements.contains(&b.pod) {
                    p.status.phase = PodPhase::Running;
                    p.status.ready = true;
                }
            }
        }
    }

    let before: BTreeMap<&str, &Pod> = current
        .pods
        .iter()
        .map(|p| (p.metadata.name.as_str(), p))
        .collect();
    let after: BTreeMap<&str, &Pod> = s
        .pods
        .iter()
        .map(|p| (p.metadata.name.as_str(), p))
        .collect();
    for name in &created_alive {
        if let Some(p) = after.get(name.as_str()) {
            out.created.push((name.clone(), p.spec.node_name.clone()));
        }
    }
    for (name, p) in &after {
        // Only a surviving original can be (re)bound; a replacement reusing
        // its name is reported under created, not bound.
        if alive_original.contains(*name) {
            if let Some(old) = before.get(name) {
                if old.spec.node_name != p.spec.node_name {
                    if let Some(n) = &p.spec.node_name {
                        out.bound.push((name.to_string(), n.clone()));
                    }
                }
            }
        }
    }
    deleted_original.sort_by(|a, b| a.metadata.name.cmp(&b.metadata.name));
    let gone: Vec<&Pod> = deleted_original.iter().collect();
    out.deleted = gone.iter().map(|p| p.metadata.name.clone()).collect();

    // Pair each Deployment's deleted bound Pods with its new Pods, in name order.
    for d in &s.deployments {
        let mine = |p: &Pod| s.owner(p).map(|o| &o.metadata.name) == Some(&d.metadata.name);
        let from = gone
            .iter()
            .filter(|p| p.spec.node_name.is_some() && mine(p));
        let to = out.created.iter().filter(|(n, _)| mine(after[n.as_str()]));
        for (old, (new, node)) in from.zip(to) {
            out.rescheduled.push(Move {
                deleted: old.metadata.name.clone(),
                from: old.spec.node_name.clone().unwrap_or_default(),
                created: new.clone(),
                to: node.clone(),
            });
        }
    }
    out.rescheduled.sort_by(|a, b| a.deleted.cmp(&b.deleted));
    out
}

fn upsert<T: Clone>(
    list: &mut Vec<T>,
    new: &T,
    name: impl Fn(&T) -> &String,
    keep_status: impl Fn(&mut T, &T),
) {
    let mut new = new.clone();
    match list.iter_mut().find(|o| name(o) == name(&new)) {
        Some(old) => {
            keep_status(&mut new, old);
            *old = new;
        }
        None => list.push(new),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleetr_api::types::{
        AccessMode, Container, DeploymentSpec, NodeSpec, NodeStatus, ObjectMeta, PodPhase, PodSpec,
        PodStatus, PodTemplate, ReplicaSyncState, Resources, Volume, VolumeClaim, VolumeClaimSpec,
        VolumeReplicaStatus, VolumeSpec, VolumeStatus,
    };

    const TTL: u64 = 10;

    fn deployment(name: &str, replicas: i64) -> Deployment {
        let app: BTreeMap<String, String> = [("app".to_string(), name.to_string())].into();
        Deployment {
            metadata: ObjectMeta {
                name: name.into(),
                ..Default::default()
            },
            spec: DeploymentSpec {
                replicas,
                scale_to_zero: None,
                rollout: None,
                selector: app.clone(),
                template: PodTemplate {
                    labels: app,
                    spec: PodSpec {
                        containers: vec![Container {
                            name: "main".into(),
                            image: "oci:test".into(),
                            resources: Resources {
                                cpu_millis: 100,
                                memory_bytes: 1,
                            },
                            ..Default::default()
                        }],
                        node_name: None,
                        ..Default::default()
                    },
                },
            },
            status: Default::default(),
        }
    }

    fn running(name: &str, app: &str, node: &str) -> Pod {
        let mut t = deployment(app, 1).spec.template;
        t.spec.node_name = Some(node.into());
        Pod {
            metadata: ObjectMeta {
                name: name.into(),
                labels: t.labels,
                ..Default::default()
            },
            spec: t.spec,
            status: PodStatus {
                phase: PodPhase::Running,
                ready: true,
                ..Default::default()
            },
        }
    }

    fn node(name: &str, cpu: u64) -> Node {
        Node {
            metadata: ObjectMeta {
                name: name.into(),
                ..Default::default()
            },
            spec: NodeSpec {
                capacity: Resources {
                    cpu_millis: cpu,
                    memory_bytes: 1 << 30,
                },
                unschedulable: false,
            },
            status: NodeStatus {
                ready: true,
                ..Default::default()
            },
        }
    }

    /// Nodes n1 (1000m) and n2 (500m), both leased at t=100; web=2 on n1 and n2.
    fn cluster() -> State {
        State {
            deployments: vec![deployment("web", 2)],
            pods: vec![running("web-0", "web", "n1"), running("web-1", "web", "n2")],
            nodes: vec![node("n1", 1000), node("n2", 500)],
            volumes: vec![],
            volume_claims: vec![],
            services: vec![],
            ingresses: vec![],
            leases: [("n1".into(), 100), ("n2".into(), 100)].into(),
            now_ms: 100,
            lease_ttl_ms: TTL,
            activity: BTreeMap::new(),
            analysis: BTreeMap::new(),
        }
    }

    fn names(v: &[(String, Option<String>)]) -> Vec<(&str, Option<&str>)> {
        v.iter().map(|(p, n)| (p.as_str(), n.as_deref())).collect()
    }

    #[test]
    fn plan_shows_garbage_collection_of_orphaned_and_stale_pods() {
        use fleetr_api::types::{Kind, OwnerRef};
        let owned = |mut p: Pod, name: &str, incarnation: u64| {
            p.metadata.owner = Some(OwnerRef {
                kind: Kind::Deployment,
                name: name.into(),
                incarnation,
            });
            p
        };
        let mut s = cluster();
        // web was recreated at revision 20; web-0 and web-1 are its old incarnation's.
        s.deployments[0].metadata.create_revision = 20;
        s.deployments[0].metadata.resource_version = 25;
        s.pods = vec![
            owned(running("web-0", "web", "n1"), "web", 7),
            owned(running("web-1", "web", "n2"), "web", 7),
            owned(running("gone-0", "gone", "n1"), "gone", 3),
        ];
        let p = plan(&s, &Proposed::default());
        assert!(p.converged, "{p:?}");
        assert_eq!(p.deleted, ["gone-0", "web-0", "web-1"]);
        assert_eq!(names(&p.created).len(), 2, "{p:?}");
        // Planning is pure: the same unchanged input gives the same plan.
        let after = plan(&s, &Proposed::default());
        assert_eq!(after, p, "dry run does not touch its input");
    }

    #[test]
    fn no_op_change_yields_an_empty_plan_and_leaves_input_untouched() {
        let s = cluster();
        let before = format!("{s:?}");
        let p = plan(&s, &Proposed::default());
        assert!(p.is_empty() && p.converged, "{p:?}");
        assert_eq!(p.moved(), 0);
        // Re-applying the same Deployment (with a stale status) is also a no-op.
        let mut same = deployment("web", 2);
        same.status = Default::default();
        let p = plan(
            &s,
            &Proposed {
                deployments: vec![same],
                ..Default::default()
            },
        );
        assert!(p.is_empty(), "{p:?}");
        assert_eq!(format!("{s:?}"), before);
    }

    #[test]
    fn reapply_bound_pod_manifest_is_a_no_op() {
        let s = cluster();
        let mut m = s.pods[1].clone();
        assert_eq!(m.spec.node_name.as_deref(), Some("n2"));
        m.spec.node_name = None;
        m.status = Default::default();
        let p = plan(
            &s,
            &Proposed {
                pods: vec![m],
                ..Default::default()
            },
        );
        assert!(p.is_empty(), "{p:?}");
        assert_eq!(p.moved(), 0);
    }

    #[test]
    fn reapplied_pod_keeps_its_status() {
        let s = cluster();
        let mut m = s.pods[0].clone();
        m.spec.node_name = None;
        m.status = Default::default();
        // Scale to 1: surplus deletion removes not-ready Pods first, so if web-0
        // lost its ready status the plan would delete web-0 instead of web-1.
        let p = plan(
            &s,
            &Proposed {
                deployments: vec![deployment("web", 1)],
                pods: vec![m],
                ..Default::default()
            },
        );
        assert_eq!(p.deleted, ["web-1"], "{p:?}");
    }

    #[test]
    fn reapplied_pod_with_explicit_node_name_overwrites_the_binding() {
        let s = cluster();
        let mut m = s.pods[1].clone();
        m.spec.node_name = Some("n1".into());
        let p = plan(
            &s,
            &Proposed {
                pods: vec![m],
                ..Default::default()
            },
        );
        assert_eq!(p.bound, [("web-1".to_string(), "n1".to_string())], "{p:?}");
    }

    #[test]
    fn scale_up_creates_and_binds_least_allocated_first() {
        let p = plan(
            &cluster(),
            &Proposed {
                deployments: vec![deployment("web", 4)],
                ..Default::default()
            },
        );
        // n1 has 900m free, n2 400m: web-2 -> n1 (800m left), web-3 -> n1 (700m).
        assert_eq!(
            names(&p.created),
            [("web-2", Some("n1")), ("web-3", Some("n1"))]
        );
        assert!(p.deleted.is_empty() && p.rescheduled.is_empty() && p.converged);
    }

    #[test]
    fn template_change_plans_the_whole_rollout() {
        let mut d = deployment("web", 2);
        d.spec.template.spec.containers[0].image = "oci:v2".into();
        let p = plan(
            &cluster(),
            &Proposed {
                deployments: vec![d],
                ..Default::default()
            },
        );
        // Two replacements, both old Pods deleted; one surge Pod at a time
        // means the replacements are bound before the old Pods go.
        assert_eq!(p.created.len(), 2, "{p:?}");
        assert!(p.created.iter().all(|(_, n)| n.is_some()), "{p:?}");
        assert_eq!(p.deleted, ["web-0", "web-1"]);
        assert!(p.converged);
    }

    #[test]
    fn rollout_reports_replacements_that_reuse_freed_pod_names() {
        // Realistic <deployment>-<n> names: a replacement reuses a name an
        // old Pod freed, so a by-name diff would hide that replacement.
        let mut s = cluster();
        s.deployments = vec![deployment("web", 3)];
        s.pods = (0..3)
            .map(|i| running(&format!("web-{i}"), "web", "n1"))
            .collect();
        s.nodes = vec![node("n1", 100_000)];
        s.leases = [("n1".into(), 100)].into();
        let mut d = deployment("web", 3);
        d.spec.template.spec.containers[0].image = "oci:v2".into();
        let p = plan(
            &s,
            &Proposed {
                deployments: vec![d],
                ..Default::default()
            },
        );
        assert!(p.converged, "{p:?}");
        assert_eq!(p.deleted, ["web-0", "web-1", "web-2"], "{p:?}");
        assert_eq!(p.created.len(), 3, "{p:?}");
        assert!(p.created.iter().all(|(_, n)| n.is_some()), "{p:?}");
        // The reused name is both a deletion and a creation, and every
        // replacement is paired in rescheduled.
        assert!(
            p.created.iter().any(|(n, _)| n == "web-2"),
            "reused name missing from created: {p:?}"
        );
        assert_eq!(p.rescheduled.len(), 3, "{p:?}");
        assert!(p.bound.is_empty(), "{p:?}");
    }

    #[test]
    fn large_rollout_plans_to_convergence() {
        // 20 replicas: one surge Pod at a time needs far more passes than
        // the old fixed cap of 16 allowed.
        let s = State {
            deployments: vec![deployment("web", 20)],
            // Old Pods get non-web-* names: replacements reuse freed
            // web-<n> names, which the by-name plan diff would hide.
            pods: (0..20)
                .map(|i| running(&format!("old-{i}"), "web", "n1"))
                .collect(),
            nodes: vec![node("n1", 100_000)],
            leases: [("n1".into(), 100)].into(),
            ..cluster()
        };
        let mut d = deployment("web", 20);
        d.spec.template.spec.containers[0].image = "oci:v2".into();
        let p = plan(
            &s,
            &Proposed {
                deployments: vec![d],
                ..Default::default()
            },
        );
        assert!(p.converged, "{p:?}");
        assert_eq!(p.created.len(), 20, "{p:?}");
        assert!(p.created.iter().all(|(_, n)| n.is_some()), "{p:?}");
        assert_eq!(p.deleted.len(), 20, "{p:?}");
    }

    #[test]
    fn small_rollout_emits_each_action_once() {
        let mut s = cluster();
        s.deployments = vec![deployment("web", 3)];
        s.pods = (0..3)
            .map(|i| running(&format!("old-{i}"), "web", "n1"))
            .collect();
        let mut d = deployment("web", 3);
        d.spec.template.spec.containers[0].image = "oci:v2".into();
        let p = plan(
            &s,
            &Proposed {
                deployments: vec![d],
                ..Default::default()
            },
        );
        assert!(p.converged, "{p:?}");
        // Exactly one replacement and one deletion per old Pod, no repeats
        // from the extra passes.
        let mut created: Vec<&str> = p.created.iter().map(|(n, _)| n.as_str()).collect();
        created.sort_unstable();
        created.dedup();
        assert_eq!(created.len(), 3, "{p:?}");
        assert_eq!(p.deleted, ["old-0", "old-1", "old-2"], "{p:?}");
        assert!(p.rolled_back.is_empty(), "{p:?}");
    }

    #[test]
    fn scale_down_deletes_highest_name_and_moves_nothing() {
        let p = plan(
            &cluster(),
            &Proposed {
                deployments: vec![deployment("web", 1)],
                ..Default::default()
            },
        );
        assert_eq!(p.deleted, ["web-1"]);
        assert!(p.created.is_empty());
        assert_eq!(p.moved(), 0);
    }

    #[test]
    fn node_loss_reschedules_its_pods_onto_live_nodes() {
        let mut s = cluster();
        s.now_ms = 105;
        s.leases.insert("n2".into(), 90); // expired at 100
        let p = plan(&s, &Proposed::default());
        assert_eq!(p.nodes_not_ready, ["n2"]);
        assert_eq!(p.deleted, ["web-1"]);
        assert_eq!(names(&p.created), [("web-2", Some("n1"))]);
        assert_eq!(
            p.rescheduled,
            [Move {
                deleted: "web-1".into(),
                from: "n2".into(),
                created: "web-2".into(),
                to: Some("n1".into()),
            }]
        );
        assert_eq!(p.moved(), 1);
        assert!(p.converged);
    }

    #[test]
    fn cordoned_node_gets_no_new_pods() {
        // Proposed Node keeps its stored status (ready) but becomes unschedulable;
        // existing Pods stay, so nothing moves.
        let mut cordoned = node("n1", 1000);
        cordoned.spec.unschedulable = true;
        cordoned.status.ready = false; // ignored: status is not applied
        let p = plan(
            &cluster(),
            &Proposed {
                nodes: vec![cordoned],
                deployments: vec![deployment("web", 4)],
                ..Default::default()
            },
        );
        assert!(p.nodes_not_ready.is_empty() && p.deleted.is_empty());
        // n2 has 400m free: two more 100m Pods fit there.
        assert_eq!(
            names(&p.created),
            [("web-2", Some("n2")), ("web-3", Some("n2"))]
        );
    }

    #[test]
    fn proposed_unscheduled_pod_is_created_and_bound() {
        let mut extra = running("solo", "solo", "x");
        extra.spec.node_name = None;
        extra.status = Default::default();
        let mut s = cluster();
        s.pods.push({
            let mut p = extra.clone();
            p.metadata.name = "waiting".into();
            p
        });
        let p = plan(
            &s,
            &Proposed {
                pods: vec![extra],
                ..Default::default()
            },
        );
        assert_eq!(names(&p.created), [("solo", Some("n1"))]);
        assert_eq!(p.bound, [("waiting".to_string(), "n1".to_string())]);
    }

    #[test]
    fn proposed_pod_with_claim_is_planned_onto_its_replica_node() {
        // n1 and n2 both hold 1000m; a 400m filler already runs on n1, so
        // least-allocated alone sends a new 100m Pod to the emptier n2. The
        // claim's Volume has an in-sync replica on n1, and that locality
        // component outweighs n1's extra load.
        let mut filler = running("filler", "filler", "n1");
        filler.spec.containers[0].resources.cpu_millis = 400;
        let s = State {
            deployments: vec![],
            pods: vec![filler],
            nodes: vec![node("n1", 1000), node("n2", 1000)],
            volumes: vec![Volume {
                metadata: ObjectMeta {
                    name: "data".into(),
                    ..Default::default()
                },
                spec: VolumeSpec {
                    size_bytes: 1 << 20,
                    replicas: 1,
                    access_mode: AccessMode::ReadWriteOnce,
                    nodes: Some(vec!["n1".into()]),
                },
                status: VolumeStatus {
                    ready: true,
                    replicas: vec![VolumeReplicaStatus {
                        node: "n1".into(),
                        state: ReplicaSyncState::InSync,
                        generation: 1,
                        corrupt_extents: 0,
                    }],
                },
            }],
            volume_claims: vec![VolumeClaim {
                metadata: ObjectMeta {
                    name: "data".into(),
                    ..Default::default()
                },
                spec: VolumeClaimSpec {
                    size_bytes: 1 << 20,
                    access_mode: AccessMode::ReadWriteOnce,
                    volume_name: Some("data".into()),
                },
            }],
            ..cluster()
        };
        let proposed = |with_claim: bool| {
            let mut p = running("new", "new", "x");
            p.spec.node_name = None;
            p.status = Default::default();
            if with_claim {
                p.spec.volume_claims = vec!["data".into()];
            }
            plan(
                &s,
                &Proposed {
                    pods: vec![p],
                    ..Default::default()
                },
            )
        };
        let with_claim = proposed(true);
        assert!(with_claim.converged, "{with_claim:?}");
        assert_eq!(names(&with_claim.created), [("new", Some("n1"))]);
        // The otherwise identical Pod without the claim goes to emptier n2,
        // so the n1 bind above comes from locality, not from the load.
        let without_claim = proposed(false);
        assert!(without_claim.converged, "{without_claim:?}");
        assert_eq!(names(&without_claim.created), [("new", Some("n2"))]);
    }
}
