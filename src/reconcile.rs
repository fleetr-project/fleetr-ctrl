//! Level-triggered Deployment reconcile.
//!
//! [`reconcile`] is a pure function of the observed [`State`]: it reads
//! Deployments, Pods, Nodes and node leases and returns the [`Action`]s that
//! move the cluster toward the desired state. It keeps no memory between
//! calls, so calling it twice on the same state yields the same actions, and
//! the caller may drop or retry actions freely. Time is an input
//! (`now_ms`), never read from a clock.
//!
//! Rules, in order:
//! 1. A Node whose lease is missing or expired is marked NotReady.
//! 2. A Pod is *live* when it is Pending or Running and is either unscheduled
//!    or bound to a live Node (Ready with a fresh lease). Owned Pods that are
//!    not live (terminal, or on a dead or unknown Node) are deleted, so the
//!    Deployment replaces them elsewhere: this is the reschedule path.
//! 3. Surplus live Pods are deleted: unscheduled first, then not-ready, then
//!    by name, highest first.
//! 4. Missing Pods are created only when every `dependsOn` target is Ready
//!    (Deployment: at least `replicas` ready live Pods; Pod: live and ready;
//!    Node: live; Volume: replica chain set and fully live; VolumeClaim: bound to
//!    a Ready Volume). Scale-down and cleanup are never gated.
//!    `template.spec.nodeName` is ignored: created Pods are always unscheduled
//!    (use `nodeSelector` to constrain placement).
//! 5. Rolling update. A live owned Pod is *outdated* when its labels differ from
//!    `template.labels` or its spec differs from `template.spec`, ignoring
//!    `spec.node_name` (set by the scheduler's bind) and status. While outdated
//!    Pods exist, a pass is one availability-first step with a surge of at most one Pod:
//!    - Outdated Pods that are not Ready serve nothing and are deleted.
//!    - Ready outdated Pods are deleted only as far as the Ready live count
//!      stays at least `replicas` (so once `replicas` current Pods are Ready,
//!      every outdated Pod goes).
//!    - Replacements are created from the template while current Pods are
//!      fewer than `replicas`, up to `replicas + 1` live Pods in total (a
//!      surge of one), and only when `dependsOn` is satisfied (the scale-up gate). A replacement that never
//!      becomes Ready therefore parks the rollout: no more creates, no deletes
//!      of Ready outdated Pods, no churn.
//!    - A scale-down during a rollout deletes outdated Pods first (through the
//!      two rules above) and, beyond the surge, not-ready Pods before Ready ones,
//!      so it never takes the last Ready Pod.
//!    - A Pod adopted by selector whose labels or spec differ from the template
//!      (for example one a human gave a debug label) is outdated and gets replaced.
//!    - Dead-Pod cleanup is never gated by rollout state.
//! 6. A Deployment's `status` mirrors what is observed *now*: `replicas` is the
//!    number of live owned Pods and `readyReplicas` the live owned Pods that
//!    are Ready (the same `pod_live` test as above, so a dead Pod awaiting
//!    deletion does not count). An [`Action::UpdateDeploymentStatus`] is
//!    emitted only when those counts differ from `status`, so a steady cluster
//!    produces no writes.

use fleetr_api::types::{
    Deployment, DeploymentStatus, Kind, Node, ObjectMeta, Pod, PodPhase, Volume, VolumeClaim,
};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet};

/// Everything the controller observes.
#[derive(Debug, Clone, Default)]
pub struct State {
    pub deployments: Vec<Deployment>,
    pub pods: Vec<Pod>,
    pub nodes: Vec<Node>,
    pub volumes: Vec<Volume>,
    pub volume_claims: Vec<VolumeClaim>,
    /// Last lease renewal time per Node name, on the caller's clock (ms).
    pub leases: BTreeMap<String, u64>,
    pub now_ms: u64,
    /// A lease renewed at `t` is fresh while `now_ms < t + lease_ttl_ms`.
    pub lease_ttl_ms: u64,
}

/// A write the caller should perform against the API server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    /// Set `status.ready = false` on this Node.
    MarkNodeNotReady {
        node: String,
    },
    DeletePod {
        name: String,
    },
    CreatePod(Pod),
    /// Set the Deployment's `status` to these observed counts (rule 5).
    UpdateDeploymentStatus {
        name: String,
        replicas: u64,
        ready_replicas: u64,
    },
}

/// Compute the actions for one reconcile pass. Output order is deterministic:
/// Node marks (by name), then per Deployment (by name) deletes, then creates,
/// then the status update.
pub fn reconcile(s: &State) -> Vec<Action> {
    let mut actions = Vec::new();

    let mut nodes: Vec<&Node> = s.nodes.iter().collect();
    nodes.sort_by(|a, b| a.metadata.name.cmp(&b.metadata.name));
    for n in &nodes {
        if n.status.ready && s.lease_expired(&n.metadata.name) {
            actions.push(Action::MarkNodeNotReady {
                node: n.metadata.name.clone(),
            });
        }
    }

    let mut deployments: Vec<&Deployment> = s.deployments.iter().collect();
    deployments.sort_by(|a, b| a.metadata.name.cmp(&b.metadata.name));
    // Pod names already taken, including Pods deleted in this pass: their
    // delete may not have landed yet when the create arrives.
    let mut used: BTreeSet<String> = s.pods.iter().map(|p| p.metadata.name.clone()).collect();

    for d in deployments {
        let owned = s.owned_pods(d);
        let (mut live, dead): (Vec<&Pod>, Vec<&Pod>) =
            owned.into_iter().partition(|p| s.pod_live(p));
        for p in dead {
            actions.push(Action::DeletePod {
                name: p.metadata.name.clone(),
            });
        }
        let observed = DeploymentStatus {
            replicas: live.len() as u64,
            ready_replicas: live.iter().filter(|p| p.status.ready).count() as u64,
        };
        let want = d.spec.replicas.max(0) as usize;
        let outdated: Vec<&Pod> = live
            .iter()
            .copied()
            .filter(|p| !pod_matches_template(p, d))
            .collect();
        let mut doomed: Vec<&Pod> = Vec::new();
        let mut create = 0;
        if outdated.is_empty() {
            if live.len() > want {
                live.sort_by_key(|p| {
                    (
                        p.spec.node_name.is_some(),
                        p.status.ready,
                        Reverse(p.metadata.name.as_str()),
                    )
                });
                doomed.extend(&live[..live.len() - want]);
            } else if live.len() < want && s.dependencies_ready(&d.metadata) {
                create = want - live.len();
            }
        } else {
            // Rolling update (rule 5). Not-ready outdated Pods first, then
            // Ready ones while the Ready count stays at `want`, highest name first.
            let mut deletable = live
                .iter()
                .filter(|p| p.status.ready)
                .count()
                .saturating_sub(want);
            let mut old = outdated.clone();
            old.sort_by_key(|p| (p.status.ready, Reverse(p.metadata.name.as_str())));
            for p in old {
                if !p.status.ready {
                    doomed.push(p);
                } else if deletable > 0 {
                    deletable -= 1;
                    doomed.push(p);
                }
            }
            let mut rest: Vec<&Pod> = live
                .iter()
                .copied()
                .filter(|p| !doomed.iter().any(|q| std::ptr::eq(*q, *p)))
                .collect();
            // Surplus beyond the one-Pod surge (a scale-down mid-rollout): the
            // plain scale-down order, so a Ready Pod is the last to go. No
            // template key is needed: not-ready outdated Pods are gone above, and
            // Ready outdated Pods outnumber `deletable` only while no current Pod
            // is Ready, so among equally-ready Pods here none is current.
            // The surge slot exists only while outdated Pods remain in `rest`, so
            // the last pass of a rollout leaves nothing for a later one.
            let cap = want + usize::from(rest.iter().any(|p| !pod_matches_template(p, d)));
            if rest.len() > cap {
                rest.sort_by_key(|p| {
                    (
                        p.spec.node_name.is_some(),
                        p.status.ready,
                        Reverse(p.metadata.name.as_str()),
                    )
                });
                let extra = rest.len() - cap;
                doomed.extend(rest.drain(..extra));
            }
            let current_left = rest.iter().filter(|p| pod_matches_template(p, d)).count();
            if s.dependencies_ready(&d.metadata) {
                // Fill up to `want` current Pods without exceeding the surge cap,
                // so applying the actions leaves nothing more to do.
                create = (want.saturating_sub(current_left)).min(cap.saturating_sub(rest.len()));
            }
        }
        for p in doomed {
            actions.push(Action::DeletePod {
                name: p.metadata.name.clone(),
            });
        }
        for _ in 0..create {
            let name = next_pod_name(&d.metadata.name, &mut used);
            let mut spec = d.spec.template.spec.clone();
            // Placement is the scheduler's job: a template `nodeName`
            // would skip filter/score/capacity and, for a missing Node,
            // make reconcile delete and recreate the Pod forever.
            spec.node_name = None;
            actions.push(Action::CreatePod(Pod {
                metadata: ObjectMeta {
                    name,
                    labels: d.spec.template.labels.clone(),
                    ..Default::default()
                },
                spec,
                status: Default::default(),
            }));
        }
        if d.status != observed {
            actions.push(Action::UpdateDeploymentStatus {
                name: d.metadata.name.clone(),
                replicas: observed.replicas,
                ready_replicas: observed.ready_replicas,
            });
        }
    }
    actions
}

impl State {
    /// A missing lease counts as expired: the Node never proved it is alive.
    fn lease_expired(&self, node: &str) -> bool {
        self.leases
            .get(node)
            .is_none_or(|&t| self.now_ms >= t.saturating_add(self.lease_ttl_ms))
    }

    fn node_live(&self, name: &str) -> bool {
        self.nodes
            .iter()
            .any(|n| n.metadata.name == name && n.status.ready)
            && !self.lease_expired(name)
    }

    fn pod_live(&self, p: &Pod) -> bool {
        matches!(p.status.phase, PodPhase::Pending | PodPhase::Running)
            && p.spec
                .node_name
                .as_deref()
                .is_none_or(|n| self.node_live(n))
    }

    /// The Deployment that owns `p`: among Deployments whose selector matches,
    /// the one whose generated-name prefix (`<deployment>-<i>`) the Pod carries,
    /// else the first by name. A Pod a Deployment created thus always stays
    /// its own, so overlapping selectors cannot make two Deployments fight.
    // shortcut: ownership is by selector and name, not an owner reference, so
    // Pods of a deleted Deployment are orphaned and never collected, and two
    // overlapping Deployments whose names share the first 61+ chars (prefix
    // truncated in next_pod_name) can still fight; add an owner field to
    // ObjectMeta (fleetr-api) when Deployment deletion must cascade.
    pub(crate) fn owner(&self, p: &Pod) -> Option<&Deployment> {
        self.deployments
            .iter()
            .filter(|d| {
                !d.spec.selector.is_empty()
                    && d.spec
                        .selector
                        .iter()
                        .all(|(k, v)| p.metadata.labels.get(k) == Some(v))
            })
            .min_by_key(|d| {
                (
                    !is_generated_name(&d.metadata.name, &p.metadata.name),
                    &d.metadata.name,
                )
            })
    }

    fn owned_pods(&self, d: &Deployment) -> Vec<&Pod> {
        self.pods
            .iter()
            .filter(|p| self.owner(p).map(|o| &o.metadata.name) == Some(&d.metadata.name))
            .collect()
    }

    /// Whether any live Pod owned by `d` is outdated (see [`reconcile`], rule 5).
    pub(crate) fn rolling_out(&self, d: &Deployment) -> bool {
        self.owned_pods(d)
            .into_iter()
            .any(|p| self.pod_live(p) && !pod_matches_template(p, d))
    }

    fn deployment_ready(&self, d: &Deployment) -> bool {
        let ready = self
            .owned_pods(d)
            .into_iter()
            .filter(|p| self.pod_live(p) && p.status.ready)
            .count();
        ready >= d.spec.replicas.max(0) as usize
    }

    /// A Volume is Ready when it exists, its replica chain `spec.nodes` is set
    /// with exactly `spec.replicas` entries, and every Node in the chain is live.
    // shortcut: Volume has no status field yet, so readiness is derived from the
    // chain and Node liveness only; it cannot tell whether replicas are in sync.
    // Replace this with the volume status once fleetr-api/fleetr-volume define one.
    fn volume_ready(&self, name: &str) -> bool {
        self.volumes.iter().any(|v| {
            v.metadata.name == name
                && v.spec.nodes.as_ref().is_some_and(|chain| {
                    // Defensive: fleetr-api validation already requires replicas >= 1.
                    !chain.is_empty()
                        && chain.len() as u64 == v.spec.replicas
                        && chain.iter().all(|n| self.node_live(n))
                })
        })
    }

    /// Every `dependsOn` target exists and is Ready. Unknown targets block.
    fn dependencies_ready(&self, m: &ObjectMeta) -> bool {
        m.depends_on.iter().all(|dep| match dep.kind {
            Kind::Node => self.node_live(&dep.name),
            Kind::Pod => self
                .pods
                .iter()
                .any(|p| p.metadata.name == dep.name && self.pod_live(p) && p.status.ready),
            Kind::Deployment => self
                .deployments
                .iter()
                .any(|d| d.metadata.name == dep.name && self.deployment_ready(d)),
            // fleetr-api validation rejects `dependsOn` targets of kind Lease (a Lease has no
            // readiness), so this is unreachable for stored objects; block defensively.
            Kind::Lease => false,
            Kind::Volume => self.volume_ready(&dep.name),
            Kind::VolumeClaim => self.volume_claims.iter().any(|c| {
                c.metadata.name == dep.name
                    && c.spec
                        .volume_name
                        .as_deref()
                        .is_some_and(|v| self.volume_ready(v))
            }),
        })
    }
}

/// Whether `p` still matches `d`'s Pod template (rule 5): same labels and spec,
/// ignoring the scheduler-set `node_name` and the status.
// hypothesis: API-server defaulting never rewrites a created Pod's spec or labels;
// if it did, every Pod would look outdated and rollouts would never settle.
// Verify with an apply + get round trip against a real server.
fn pod_matches_template(p: &Pod, d: &Deployment) -> bool {
    let mut spec = p.spec.clone();
    spec.node_name = None;
    let mut want = d.spec.template.spec.clone();
    want.node_name = None;
    p.metadata.labels == d.spec.template.labels && spec == want
}

/// `pod` has the shape [`next_pod_name`] gives `deployment`'s Pods.
fn is_generated_name(deployment: &str, pod: &str) -> bool {
    pod.rsplit_once('-').is_some_and(|(prefix, i)| {
        !i.is_empty()
            && i.bytes().all(|b| b.is_ascii_digit())
            && deployment.starts_with(prefix)
            && (prefix.len() == deployment.len() || pod.len() == 63)
    })
}

/// `<deployment>-<i>` with the smallest unused `i`, truncating the prefix so
/// the result stays a valid DNS label (at most 63 chars).
fn next_pod_name(deployment: &str, used: &mut BTreeSet<String>) -> String {
    let name = (0u64..)
        .map(|i| {
            let suffix = format!("-{i}");
            let keep = deployment.len().min(63 - suffix.len());
            format!("{}{suffix}", &deployment[..keep])
        })
        .find(|n| !used.contains(n))
        .expect("u64 suffixes do not run out");
    used.insert(name.clone());
    name
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleetr_api::types::{
        AccessMode, Condition, Container, DependsOn, DeploymentSpec, NodeSpec, NodeStatus, PodSpec,
        PodStatus, PodTemplate, VolumeClaimSpec, VolumeSpec,
    };

    const TTL: u64 = 10;

    fn labels(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    fn deployment(name: &str, replicas: i64) -> Deployment {
        let app = labels(&[("app", name)]);
        Deployment {
            metadata: ObjectMeta {
                name: name.into(),
                ..Default::default()
            },
            spec: DeploymentSpec {
                replicas,
                selector: app.clone(),
                template: PodTemplate {
                    labels: app,
                    spec: PodSpec {
                        containers: vec![Container {
                            name: "main".into(),
                            image: "oci:test".into(),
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

    fn needs(mut d: Deployment, kind: Kind, name: &str) -> Deployment {
        d.metadata.depends_on.push(DependsOn {
            kind,
            name: name.into(),
            condition: Condition::Ready,
        });
        d
    }

    fn pod(name: &str, app: &str, node: Option<&str>, phase: PodPhase, ready: bool) -> Pod {
        let mut p = deployment(app, 1).spec.template;
        p.spec.node_name = node.map(Into::into);
        Pod {
            metadata: ObjectMeta {
                name: name.into(),
                labels: p.labels,
                ..Default::default()
            },
            spec: p.spec,
            status: PodStatus { phase, ready },
        }
    }

    fn running(name: &str, app: &str, node: &str) -> Pod {
        pod(name, app, Some(node), PodPhase::Running, true)
    }

    fn node(name: &str, ready: bool) -> Node {
        Node {
            metadata: ObjectMeta {
                name: name.into(),
                ..Default::default()
            },
            spec: NodeSpec::default(),
            status: NodeStatus { ready },
        }
    }

    /// One live node `n1` (renewed at t=100, now=100).
    fn state(deployments: Vec<Deployment>, pods: Vec<Pod>) -> State {
        State {
            deployments,
            pods,
            nodes: vec![node("n1", true)],
            volumes: vec![],
            volume_claims: vec![],
            leases: BTreeMap::new(),
            now_ms: 100,
            lease_ttl_ms: TTL,
        }
        .with_lease("n1", 100)
    }

    impl State {
        fn with_lease(mut self, n: &str, t: u64) -> Self {
            self.leases.insert(n.into(), t);
            self
        }
    }

    /// `reconcile` minus the status writes, for tests about Pod and Node actions.
    fn reconcile_pods(s: &State) -> Vec<Action> {
        let mut a = reconcile(s);
        a.retain(|x| !matches!(x, Action::UpdateDeploymentStatus { .. }));
        a
    }

    fn created(a: &[Action]) -> Vec<&str> {
        a.iter()
            .filter_map(|a| match a {
                Action::CreatePod(p) => Some(p.metadata.name.as_str()),
                _ => None,
            })
            .collect()
    }

    fn deleted(a: &[Action]) -> Vec<&str> {
        a.iter()
            .filter_map(|a| match a {
                Action::DeletePod { name } => Some(name.as_str()),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn template_node_name_is_cleared_on_created_pods() {
        let mut d = deployment("web", 2);
        d.spec.template.spec.node_name = Some("n1".into());
        d.spec
            .template
            .spec
            .node_selector
            .insert("disk".into(), "ssd".into());
        let a = reconcile(&state(vec![d.clone()], vec![]));
        assert_eq!(created(&a), ["web-0", "web-1"]);
        for act in &a {
            if let Action::CreatePod(p) = act {
                assert_eq!(p.spec.node_name, None);
                let mut want = d.spec.template.spec.clone();
                want.node_name = None;
                assert_eq!(p.spec, want, "other template fields are preserved");
            }
        }
    }

    #[test]
    fn template_naming_missing_node_does_not_churn() {
        let mut d = deployment("web", 2);
        d.spec.template.spec.node_name = Some("ghost".into());
        let mut s = state(vec![d], vec![]);
        for act in reconcile(&s) {
            if let Action::CreatePod(p) = act {
                s.pods.push(p);
            }
        }
        assert_eq!(s.pods.len(), 2);
        let again = reconcile(&s);
        assert!(
            !again
                .iter()
                .any(|x| matches!(x, Action::DeletePod { .. } | Action::CreatePod(_))),
            "{again:?}"
        );
    }

    #[test]
    fn scale_up_creates_pods_from_template() {
        let d = deployment("web", 2);
        let a = reconcile(&state(vec![d.clone()], vec![]));
        assert_eq!(created(&a), ["web-0", "web-1"]);
        let Action::CreatePod(p) = &a[0] else {
            unreachable!()
        };
        assert_eq!(p.metadata.labels, d.spec.template.labels);
        assert_eq!(p.spec, d.spec.template.spec);
        assert_eq!(p.metadata.resource_version, 0);
        assert_eq!(p.validate(), Ok(()));
    }

    #[test]
    fn status_counts_live_and_ready_pods_and_is_written_once() {
        let mut s = state(
            vec![deployment("web", 2)],
            vec![running("web-0", "web", "n1"), running("web-1", "web", "n1")],
        );
        let a = reconcile(&s);
        assert_eq!(status_updates(&a), [("web", 2, 2)]);
        assert_eq!(a.len(), 1, "only the status write: {a:?}");
        apply(&mut s, &a);
        assert_eq!(reconcile(&s), [], "second pass writes nothing");
    }

    #[test]
    fn status_excludes_dead_pods_and_counts_unready_pods_only_as_replicas() {
        let mut d = deployment("web", 3);
        d.status = DeploymentStatus {
            replicas: 3,
            ready_replicas: 3,
        };
        let s = state(
            vec![d],
            vec![
                running("web-0", "web", "n1"),
                pod("web-1", "web", Some("n1"), PodPhase::Running, false),
                pod("web-2", "web", Some("n1"), PodPhase::Failed, false),
            ],
        );
        let a = reconcile(&s);
        assert_eq!(deleted(&a), ["web-2"]);
        assert_eq!(status_updates(&a), [("web", 2, 1)]);
    }

    #[test]
    fn matching_status_emits_no_status_action() {
        let mut d = deployment("web", 1);
        d.status = DeploymentStatus {
            replicas: 1,
            ready_replicas: 1,
        };
        let s = state(vec![d], vec![running("web-0", "web", "n1")]);
        assert_eq!(reconcile(&s), []);
    }

    #[test]
    fn steady_state_is_a_no_op_and_names_skip_taken_ones() {
        let s = state(
            vec![deployment("web", 2)],
            vec![running("web-0", "web", "n1"), running("web-1", "web", "n1")],
        );
        assert_eq!(reconcile_pods(&s), []);
        // web-1 is taken by a Pod of another app; the replacement gets web-2.
        let s = state(
            vec![deployment("web", 2)],
            vec![running("web-0", "web", "n1"), running("web-1", "db", "n1")],
        );
        assert_eq!(created(&reconcile(&s)), ["web-2"]);
    }

    #[test]
    fn scale_down_prefers_unscheduled_then_not_ready_then_highest_name() {
        let s = state(
            vec![deployment("web", 1)],
            vec![
                running("web-0", "web", "n1"),
                running("web-1", "web", "n1"),
                pod("web-2", "web", Some("n1"), PodPhase::Running, false),
                pod("web-3", "web", None, PodPhase::Pending, false),
            ],
        );
        assert_eq!(deleted(&reconcile(&s)), ["web-3", "web-2", "web-1"]);
        let mut s = s;
        s.deployments[0].spec.replicas = 0;
        assert_eq!(reconcile_pods(&s).len(), 4);
    }

    #[test]
    fn terminal_pods_are_deleted_and_replaced() {
        let s = state(
            vec![deployment("web", 2)],
            vec![
                running("web-0", "web", "n1"),
                pod("web-1", "web", Some("n1"), PodPhase::Failed, false),
                pod("web-2", "web", Some("n1"), PodPhase::Succeeded, false),
            ],
        );
        let a = reconcile(&s);
        assert_eq!(deleted(&a), ["web-1", "web-2"]);
        assert_eq!(
            created(&a),
            ["web-3"],
            "names of pending deletes are not reused"
        );
    }

    #[test]
    fn expired_lease_marks_node_not_ready_and_reschedules_its_pods() {
        let mut s = state(
            vec![deployment("web", 2)],
            vec![running("web-0", "web", "n1"), running("web-1", "web", "n2")],
        );
        s.nodes.push(node("n2", true));
        s.nodes.push(node("n3", true)); // no lease at all
        s = s.with_lease("n2", 100 - TTL); // expires exactly now
        let a = reconcile(&s);
        assert_eq!(
            a[..2],
            [
                Action::MarkNodeNotReady { node: "n2".into() },
                Action::MarkNodeNotReady { node: "n3".into() },
            ]
        );
        assert_eq!(deleted(&a), ["web-1"]);
        assert_eq!(created(&a), ["web-2"]);

        // One millisecond earlier the lease is still fresh.
        s.now_ms -= 1;
        assert_eq!(
            reconcile_pods(&s),
            [Action::MarkNodeNotReady { node: "n3".into() }]
        );
    }

    #[test]
    fn pods_on_not_ready_or_unknown_nodes_are_replaced_without_marking() {
        let mut s = state(
            vec![deployment("web", 2)],
            vec![
                running("web-0", "web", "n2"),
                running("web-1", "web", "ghost"),
            ],
        );
        s.nodes.push(node("n2", false));
        s = s.with_lease("n2", 100); // fresh lease does not override NotReady
        let a = reconcile(&s);
        assert_eq!(deleted(&a), ["web-0", "web-1"]);
        assert_eq!(created(&a), ["web-2", "web-3"]);
        assert!(!a
            .iter()
            .any(|a| matches!(a, Action::MarkNodeNotReady { .. })));
    }

    #[test]
    fn depends_on_deployment_waits_for_ready_replicas() {
        let db = deployment("db", 2);
        let web = needs(deployment("web", 1), Kind::Deployment, "db");
        // db has one ready Pod and one not-ready Pod: web must wait.
        let mut s = state(
            vec![web, db],
            vec![
                running("db-0", "db", "n1"),
                pod("db-1", "db", Some("n1"), PodPhase::Running, false),
            ],
        );
        assert_eq!(reconcile_pods(&s), []);
        s.pods[1].status.ready = true;
        assert_eq!(created(&reconcile(&s)), ["web-0"]);
        // A ready Pod on a dead node does not count.
        s.nodes.push(node("n2", true));
        s.pods[1].spec.node_name = Some("n2".into());
        let a = reconcile(&s);
        assert!(created(&a).iter().all(|n| n.starts_with("db-")), "{a:?}");
    }

    #[test]
    fn depends_on_pod_node_and_unknown_targets() {
        let s = |dep_kind, dep: &str| {
            state(
                vec![needs(deployment("web", 1), dep_kind, dep)],
                vec![
                    running("cfg", "x", "n1"),
                    pod("slow", "x", Some("n1"), PodPhase::Running, false),
                ],
            )
        };
        assert_eq!(created(&reconcile(&s(Kind::Pod, "cfg"))), ["web-0"]);
        assert_eq!(reconcile(&s(Kind::Pod, "slow")), []);
        assert_eq!(reconcile(&s(Kind::Pod, "missing")), []);
        assert_eq!(created(&reconcile(&s(Kind::Node, "n1"))), ["web-0"]);
        assert_eq!(reconcile(&s(Kind::Node, "n9")), []);
        assert_eq!(reconcile(&s(Kind::Deployment, "missing")), []);
        // A Lease has no readiness: a dependency on one always blocks, even if the name matches
        // a Node that is live (validation rejects it upstream; this is the defensive arm).
        assert_eq!(reconcile(&s(Kind::Lease, "n1")), []);
        assert_eq!(reconcile(&s(Kind::Lease, "missing")), []);
        // Absent Volume / VolumeClaim blocks (readiness: see the volume tests).
        assert_eq!(reconcile(&s(Kind::Volume, "data")), []);
        assert_eq!(reconcile(&s(Kind::VolumeClaim, "data")), []);
        // replicas = 0 is trivially Ready.
        let mut st = s(Kind::Deployment, "db");
        st.deployments.push(deployment("db", 0));
        assert_eq!(created(&reconcile(&st)), ["web-0"]);
    }

    fn volume(name: &str, replicas: u64, chain: Option<&[&str]>) -> Volume {
        Volume {
            metadata: ObjectMeta {
                name: name.into(),
                ..Default::default()
            },
            spec: VolumeSpec {
                size_bytes: 1 << 20,
                replicas,
                access_mode: AccessMode::ReadWriteOnce,
                nodes: chain.map(|c| c.iter().map(|n| n.to_string()).collect()),
            },
        }
    }

    fn claim(name: &str, volume: Option<&str>) -> VolumeClaim {
        VolumeClaim {
            metadata: ObjectMeta {
                name: name.into(),
                ..Default::default()
            },
            spec: VolumeClaimSpec {
                size_bytes: 1 << 20,
                access_mode: AccessMode::ReadWriteOnce,
                volume_name: volume.map(Into::into),
            },
        }
    }

    /// Nodes n1 (live) and n2 (Ready but no lease, so dead); web depends on `kind/dep`.
    fn volume_state(kind: Kind, dep: &str) -> State {
        let mut s = state(vec![needs(deployment("web", 1), kind, dep)], vec![]);
        s.nodes.push(node("n2", true));
        s
    }

    #[test]
    fn depends_on_volume_needs_a_full_live_chain() {
        let starts = |v: Volume| {
            let mut s = volume_state(Kind::Volume, "data");
            s.volumes.push(v);
            !created(&reconcile(&s)).is_empty()
        };
        assert!(starts(volume("data", 1, Some(&["n1"]))));
        assert!(!starts(volume("data", 1, None)), "chain unset");
        assert!(!starts(volume("data", 2, Some(&["n1"]))), "chain too short");
        assert!(
            !starts(volume("data", 1, Some(&["n1", "n1"]))),
            "chain too long"
        );
        assert!(
            !starts(volume("data", 2, Some(&["n1", "n2"]))),
            "n2 has no lease"
        );
        assert!(
            !starts(volume("data", 2, Some(&["n1", "n9"]))),
            "unknown node"
        );
        assert!(!starts(volume("other", 1, Some(&["n1"]))), "wrong name");
        // A dead node in the chain blocks even after it was Ready: expire n1's lease.
        let mut s = volume_state(Kind::Volume, "data");
        s.volumes.push(volume("data", 1, Some(&["n1"])));
        s.now_ms = 100 + TTL;
        assert_eq!(created(&reconcile(&s)), [] as [&str; 0]);
    }

    #[test]
    fn depends_on_volume_claim_needs_a_bound_ready_volume() {
        let starts = |c: VolumeClaim, v: Vec<Volume>| {
            let mut s = volume_state(Kind::VolumeClaim, "pvc");
            s.volume_claims.push(c);
            s.volumes = v;
            !created(&reconcile(&s)).is_empty()
        };
        let ready = || volume("data", 1, Some(&["n1"]));
        assert!(starts(claim("pvc", Some("data")), vec![ready()]));
        assert!(!starts(claim("pvc", None), vec![ready()]), "unbound");
        assert!(
            !starts(claim("pvc", Some("gone")), vec![ready()]),
            "volume absent"
        );
        assert!(
            !starts(claim("pvc", Some("data")), vec![volume("data", 1, None)]),
            "volume not ready"
        );
        assert!(
            !starts(claim("other", Some("data")), vec![ready()]),
            "wrong name"
        );
    }

    #[test]
    fn blocked_dependencies_still_allow_scale_down_and_cleanup() {
        let web = needs(deployment("web", 1), Kind::Deployment, "missing");
        let s = state(
            vec![web],
            vec![
                running("web-0", "web", "n1"),
                running("web-1", "web", "n1"),
                pod("web-2", "web", Some("n1"), PodPhase::Failed, false),
            ],
        );
        assert_eq!(deleted(&reconcile(&s)), ["web-2", "web-1"]);
    }

    /// `a-wide` selects `tier=web`; `b-narrow` selects `app=b-narrow` and its
    /// template also carries `tier=web`, so both selectors match its Pods.
    fn overlapping() -> (Deployment, Deployment) {
        let mut wide = deployment("a-wide", 1);
        wide.spec.selector = labels(&[("tier", "web")]);
        wide.spec
            .template
            .labels
            .insert("tier".into(), "web".into());
        let mut narrow = deployment("b-narrow", 1);
        narrow
            .spec
            .template
            .labels
            .insert("tier".into(), "web".into());
        assert_eq!(wide.validate(), Ok(()));
        assert_eq!(narrow.validate(), Ok(()));
        (wide, narrow)
    }

    #[test]
    fn unowned_pods_are_left_alone_and_overlaps_go_by_generated_name() {
        let (wide, narrow) = overlapping();
        let tier = |mut p: Pod| {
            p.metadata.labels.insert("tier".into(), "web".into());
            p
        };
        let s = state(
            vec![narrow, wide],
            vec![
                tier(running("b-narrow-0", "b-narrow", "n1")),
                tier(running("shared", "a-wide", "n1")),
                running("lone", "zzz", "n1"),
            ],
        );
        // b-narrow-0 is b-narrow's by name; `shared` falls back to the first
        // matching Deployment by name (a-wide); `lone` matches nobody.
        assert_eq!(s.owner(&s.pods[0]).unwrap().metadata.name, "b-narrow");
        assert_eq!(s.owner(&s.pods[1]).unwrap().metadata.name, "a-wide");
        assert!(s.owner(&s.pods[2]).is_none());
        assert_eq!(reconcile_pods(&s), []);
    }

    #[test]
    fn overlapping_selectors_converge() {
        let (wide, narrow) = overlapping();
        let mut s = state(vec![wide, narrow], vec![]);
        for _pass in 0..10 {
            let a = reconcile(&s);
            if a.is_empty() {
                let names: Vec<&str> = s.pods.iter().map(|p| p.metadata.name.as_str()).collect();
                assert_eq!(names, ["a-wide-0", "b-narrow-0"]);
                return;
            }
            apply(&mut s, &a);
            for p in &mut s.pods {
                p.spec.node_name = Some("n1".into());
                p.status.phase = PodPhase::Running;
                p.status.ready = true;
            }
        }
        panic!("no fixpoint: {:?}", reconcile(&s));
    }

    #[test]
    fn generated_names_match_only_their_deployment() {
        assert!(is_generated_name("web", "web-0"));
        assert!(is_generated_name("web", "web-17"));
        assert!(!is_generated_name("web", "web-"));
        assert!(!is_generated_name("web", "web-x"));
        assert!(!is_generated_name("web", "webx-0"));
        assert!(!is_generated_name("we", "web-0"));
        assert!(!is_generated_name("web", "web-1-0"));
        assert!(is_generated_name("web-1", "web-1-0"));
        let long = "x".repeat(63);
        let mut used = BTreeSet::new();
        for _ in 0..12 {
            assert!(is_generated_name(&long, &next_pod_name(&long, &mut used)));
        }
        assert!(!is_generated_name(&long, "xx-0"));
    }

    #[test]
    fn long_deployment_names_yield_valid_pod_names() {
        let name = "x".repeat(63);
        let mut used = BTreeSet::new();
        let first = next_pod_name(&name, &mut used);
        assert_eq!(first.len(), 63);
        assert!(first.ends_with("-0"));
        for _ in 0..20 {
            let n = next_pod_name(&name, &mut used);
            assert!(fleetr_api::types::is_dns_label(&n), "{n}");
        }
        assert_eq!(used.len(), 21);
    }

    // ---- rolling update ----

    fn with_image(mut d: Deployment, image: &str) -> Deployment {
        d.spec.template.spec.containers[0].image = image.into();
        d
    }

    fn new_pods<'a>(s: &'a State, d: &Deployment) -> Vec<&'a Pod> {
        s.pods
            .iter()
            .filter(|p| pod_matches_template(p, d))
            .collect()
    }

    #[test]
    fn template_change_rolls_out_one_surge_pod_at_a_time_and_converges() {
        let d = with_image(deployment("web", 2), "oci:v2");
        let mut s = state(
            vec![d.clone()],
            vec![running("web-0", "web", "n1"), running("web-1", "web", "n1")],
        );
        // Pass 1: exactly one replacement, nothing deleted (old Pods serve).
        let a = reconcile_pods(&s);
        assert_eq!((created(&a), deleted(&a)), (vec!["web-2"], vec![]));
        apply(&mut s, &a);
        // The replacement is bound but not ready: parked, no churn.
        s.pods[2].spec.node_name = Some("n1".into());
        s.pods[2].status = PodStatus {
            phase: PodPhase::Running,
            ready: false,
        };
        assert_eq!(reconcile_pods(&s), []);
        // Once it is ready one old Pod goes and the second replacement starts.
        s.pods[2].status.ready = true;
        let a = reconcile_pods(&s);
        assert_eq!((created(&a), deleted(&a)), (vec!["web-3"], vec!["web-1"]));
        apply(&mut s, &a);
        for p in s.pods.iter_mut().filter(|p| p.metadata.name == "web-3") {
            p.spec.node_name = Some("n1".into());
            p.status = PodStatus {
                phase: PodPhase::Running,
                ready: true,
            };
        }
        // Second replacement ready: the last old Pod is deleted, nothing created.
        let a = reconcile_pods(&s);
        assert_eq!((created(&a), deleted(&a)), (vec![], vec!["web-0"]));
        apply(&mut s, &a);
        assert_eq!(new_pods(&s, &d).len(), 2);
        assert_eq!(s.pods.len(), 2);
        assert_eq!(reconcile_pods(&s), []);
    }

    #[test]
    fn unready_replacement_parks_the_rollout_without_churn() {
        let d = with_image(deployment("web", 2), "oci:v2");
        let mut fresh = pod("web-2", "web", Some("n1"), PodPhase::Running, false);
        fresh.spec = {
            let mut sp = d.spec.template.spec.clone();
            sp.node_name = Some("n1".into());
            sp
        };
        let s = state(
            vec![d],
            vec![
                running("web-0", "web", "n1"),
                running("web-1", "web", "n1"),
                fresh,
            ],
        );
        assert_eq!(reconcile_pods(&s), []);
    }

    #[test]
    fn scheduler_set_node_name_is_not_template_drift() {
        let mut d = deployment("web", 2);
        d.spec.template.spec.node_name = Some("elsewhere".into());
        let s = state(
            vec![d],
            vec![running("web-0", "web", "n1"), running("web-1", "web", "n1")],
        );
        assert_eq!(reconcile_pods(&s), []);
        assert!(!s.rolling_out(&s.deployments[0]));
    }

    #[test]
    fn label_drift_is_outdated_too() {
        let mut d = deployment("web", 1);
        d.spec.template.labels.insert("tier".into(), "web".into());
        let s = state(vec![d], vec![running("web-0", "web", "n1")]);
        assert_eq!(created(&reconcile_pods(&s)), ["web-1"]);
    }

    #[test]
    fn not_ready_outdated_pods_are_replaced_and_ready_ones_kept_below_replicas() {
        let d = with_image(deployment("web", 2), "oci:v2");
        let sick = pod("web-1", "web", Some("n1"), PodPhase::Running, false);
        let s = state(vec![d], vec![running("web-0", "web", "n1"), sick]);
        // The sick old Pod serves nothing and goes; the ready one stays.
        let a = reconcile_pods(&s);
        assert_eq!(
            (created(&a), deleted(&a)),
            (vec!["web-2", "web-3"], vec!["web-1"])
        );
    }

    #[test]
    fn scale_down_during_rollout_deletes_outdated_pods_first() {
        let d = with_image(deployment("web", 1), "oci:v2");
        let mut cur = running("web-2", "web", "n1");
        cur.spec = d.spec.template.spec.clone();
        cur.spec.node_name = Some("n1".into());
        let s = state(
            vec![d],
            vec![
                running("web-0", "web", "n1"),
                running("web-1", "web", "n1"),
                cur,
            ],
        );
        // The current Pod is ready, so every outdated Pod is deleted, not web-2.
        let a = reconcile_pods(&s);
        assert_eq!((created(&a), deleted(&a)), (vec![], vec!["web-1", "web-0"]));
    }

    #[test]
    fn scale_down_mid_rollout_never_deletes_the_last_ready_pods() {
        // Rollout of 3 mid-way, current Pods not Ready yet, user scales to 1.
        let d = with_image(deployment("web", 1), "oci:v2");
        let cur = |name: &str| {
            let mut p = pod(name, "web", Some("n1"), PodPhase::Running, false);
            p.spec = d.spec.template.spec.clone();
            p.spec.node_name = Some("n1".into());
            p
        };
        let s = state(
            vec![d.clone()],
            vec![
                running("web-0", "web", "n1"),
                running("web-1", "web", "n1"),
                cur("web-2"),
                cur("web-3"),
            ],
        );
        let a = reconcile_pods(&s);
        let mut after = s.clone();
        apply(&mut after, &a);
        assert!(
            after.pods.iter().any(|p| p.status.ready),
            "a Ready Pod must survive: {a:?}"
        );
        // Exactly one Ready old Pod is surplus; the surge slot holds one current Pod.
        assert_eq!((created(&a), deleted(&a)), (vec![], vec!["web-1", "web-3"]));
    }

    #[test]
    fn surplus_beyond_the_surge_deletes_not_ready_pods_first() {
        let d = with_image(deployment("web", 1), "oci:v2");
        let cur = |name: &str| {
            let mut p = pod(name, "web", Some("n1"), PodPhase::Running, false);
            p.spec = d.spec.template.spec.clone();
            p.spec.node_name = Some("n1".into());
            p
        };
        let s = state(
            vec![d.clone()],
            vec![
                running("web-0", "web", "n1"),
                cur("web-1"),
                cur("web-2"),
                cur("web-3"),
            ],
        );
        let a = reconcile_pods(&s);
        // 4 live > replicas + 1: two not-ready current Pods go, the Ready old Pod stays.
        assert_eq!((created(&a), deleted(&a)), (vec![], vec!["web-3", "web-2"]));
    }

    #[test]
    fn last_rollout_pass_is_a_fixpoint() {
        let d0 = with_image(deployment("web", 0), "oci:v2");
        let d1 = with_image(deployment("web", 1), "oci:v2");
        let cur = |d: &Deployment, name: &str, ready: bool| {
            let mut p = pod(name, "web", Some("n1"), PodPhase::Running, ready);
            p.spec = d.spec.template.spec.clone();
            p.spec.node_name = Some("n1".into());
            p
        };
        let worlds = [
            (
                d0.clone(),
                vec![running("web-0", "web", "n1"), cur(&d0, "web-1", false)],
            ),
            (
                d1.clone(),
                vec![
                    running("web-0", "web", "n1"),
                    cur(&d1, "web-1", true),
                    cur(&d1, "web-2", false),
                ],
            ),
        ];
        for (d, pods) in worlds {
            let mut s = state(vec![d], pods);
            let a = reconcile_pods(&s);
            apply(&mut s, &a);
            assert_eq!(reconcile_pods(&s), [], "after {a:?}");
        }
    }

    #[test]
    fn rollout_waits_for_depends_on_but_still_cleans_up() {
        let d = needs(
            with_image(deployment("web", 1), "oci:v2"),
            Kind::Deployment,
            "nope",
        );
        let dead = pod("web-1", "web", None, PodPhase::Failed, false);
        let s = state(vec![d], vec![running("web-0", "web", "n1"), dead]);
        let a = reconcile_pods(&s);
        assert_eq!((created(&a), deleted(&a)), (vec![], vec!["web-1"]));
    }

    // ---- randomized convergence ----

    struct Rng(u64);
    impl Rng {
        fn below(&mut self, n: u64) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0 % n
        }
        fn chance(&mut self, n: u64) -> bool {
            self.below(n) == 0
        }
    }

    fn apply(s: &mut State, actions: &[Action]) {
        for a in actions {
            match a {
                Action::MarkNodeNotReady { node } => {
                    let n = s.nodes.iter_mut().find(|n| &n.metadata.name == node);
                    let n = n.expect("marked node exists");
                    assert!(n.status.ready, "marked node was ready");
                    n.status.ready = false;
                }
                Action::DeletePod { name } => {
                    let before = s.pods.len();
                    s.pods.retain(|p| &p.metadata.name != name);
                    assert_eq!(s.pods.len() + 1, before, "deleted pod {name} exists");
                }
                Action::CreatePod(p) => {
                    assert!(
                        s.pods.iter().all(|q| q.metadata.name != p.metadata.name),
                        "duplicate {}",
                        p.metadata.name
                    );
                    assert_eq!(p.validate(), Ok(()));
                    s.pods.push(p.clone());
                }
                Action::UpdateDeploymentStatus {
                    name,
                    replicas,
                    ready_replicas,
                } => {
                    let d = s.deployments.iter_mut().find(|d| &d.metadata.name == name);
                    let d = d.expect("updated deployment exists");
                    d.status = DeploymentStatus {
                        replicas: *replicas,
                        ready_replicas: *ready_replicas,
                    };
                }
            }
        }
    }

    fn status_updates(a: &[Action]) -> Vec<(&str, u64, u64)> {
        a.iter()
            .filter_map(|a| match a {
                Action::UpdateDeploymentStatus {
                    name,
                    replicas,
                    ready_replicas,
                } => Some((name.as_str(), *replicas, *ready_replicas)),
                _ => None,
            })
            .collect()
    }

    fn random_state(r: &mut Rng) -> (State, Vec<String>) {
        let mut s = State {
            now_ms: 1000,
            lease_ttl_ms: TTL,
            ..Default::default()
        };
        let node_names: Vec<String> = (0..r.below(4)).map(|i| format!("n{i}")).collect();
        for n in &node_names {
            s.nodes.push(node(n, r.chance(2)));
            if !r.chance(4) {
                s.leases.insert(n.clone(), 1000 - r.below(2 * TTL));
            }
        }
        let dep_names: Vec<String> = (0..1 + r.below(5)).map(|i| format!("d{i}")).collect();
        for (i, name) in dep_names.iter().enumerate() {
            let mut d = deployment(name, r.below(4) as i64);
            // Every template carries tier=web; some Deployments select only that,
            // so their selector overlaps every other Deployment's Pods.
            d.spec.template.labels.insert("tier".into(), "web".into());
            if r.chance(3) {
                d.spec.selector = labels(&[("tier", "web")]);
            }
            // Some templates pin a Node (existing or not); reconcile must ignore it.
            if r.chance(3) {
                d.spec.template.spec.node_name = Some(format!("n{}", r.below(6)));
            }
            // Only earlier Deployments: the graph stays acyclic, as validated input would be.
            for earlier in &dep_names[..i] {
                if r.chance(3) {
                    d = needs(d, Kind::Deployment, earlier);
                }
            }
            if !node_names.is_empty() && r.chance(5) {
                let n = &node_names[r.below(node_names.len() as u64) as usize];
                d = needs(d, Kind::Node, n);
            }
            if r.chance(10) {
                d = needs(d, Kind::Deployment, "nope");
            }
            // Template drift: Pods built below keep the old image, so a rollout is due.
            if r.chance(3) {
                d.spec.template.spec.containers[0].image = "oci:v2".into();
            }
            s.deployments.push(d);
            for j in 0..r.below(5) {
                let phases = [
                    PodPhase::Pending,
                    PodPhase::Running,
                    PodPhase::Succeeded,
                    PodPhase::Failed,
                ];
                let phase = phases[r.below(4) as usize];
                let node = match r.below(3) {
                    0 => None,
                    1 => Some("ghost".to_string()),
                    _ if node_names.is_empty() => None,
                    _ => Some(node_names[r.below(node_names.len() as u64) as usize].clone()),
                };
                // Generated-style names, so ownership (and the oracle's app=<name>
                // view of it) stays with the Deployment that made the Pod.
                let mut p = pod(
                    &format!("{name}-{}", 10 + j),
                    name,
                    None,
                    phase,
                    r.chance(2),
                );
                p.metadata.labels.insert("tier".into(), "web".into());
                p.spec.node_name = node;
                s.pods.push(p);
            }
        }
        (s, node_names)
    }

    #[test]
    fn random_worlds_converge_and_are_level_triggered() {
        let mut r = Rng(0x2545_f491_4f6c_dd1d);
        for seed in 0..400 {
            let (mut s, node_names) = random_state(&mut r);
            // Nodes that stop renewing their lease (a crash). Never revived.
            let crashed: BTreeSet<&String> = node_names.iter().filter(|_| r.chance(3)).collect();
            let mut converged = false;
            for _step in 0..200 {
                let a = reconcile(&s);
                assert_eq!(a, reconcile(&s.clone()), "deterministic");
                for act in &a {
                    if let Action::CreatePod(p) = act {
                        let owner = s.owner(p).expect("created pod is owned");
                        assert!(
                            oracle_deps_ready(&s, owner),
                            "seed {seed}: {} created with unmet dependencies",
                            p.metadata.name
                        );
                    }
                }
                let mut after = s.clone();
                apply(&mut after, &a);
                // Status mirrors the Pods observed now, so the Pod changes of this
                // pass may leave one more status write; applying it must settle.
                let again = reconcile(&after);
                assert!(
                    again
                        .iter()
                        .all(|x| matches!(x, Action::UpdateDeploymentStatus { .. })),
                    "seed {seed}: applying the actions reaches a fixpoint, got {again:?}"
                );
                apply(&mut after, &again);
                assert_eq!(reconcile(&after), [], "seed {seed}: status writes settle");

                // World step: time passes, live agents renew and report Ready,
                // the scheduler binds, bound Pods start, then become Ready.
                let mut world = after.clone();
                world.now_ms += 1 + r.below(3);
                for n in &mut world.nodes {
                    if !crashed.contains(&n.metadata.name) {
                        world.leases.insert(n.metadata.name.clone(), world.now_ms);
                        n.status.ready = true;
                    }
                }
                let live: Vec<String> = node_names
                    .iter()
                    .filter(|n| world.node_live(n))
                    .cloned()
                    .collect();
                for p in &mut world.pods {
                    if p.spec.node_name.is_none() && !live.is_empty() {
                        p.spec.node_name = Some(live[r.below(live.len() as u64) as usize].clone());
                    } else if p.spec.node_name.is_some() {
                        // Deterministic so that "nothing changed" really means quiescent.
                        match p.status.phase {
                            PodPhase::Pending => p.status.phase = PodPhase::Running,
                            PodPhase::Running => p.status.ready = true,
                            _ => {}
                        }
                    }
                }
                let quiet = a.is_empty()
                    && world.pods == s.pods
                    && world.nodes == s.nodes
                    && crashed.iter().all(|n| s.lease_expired(n));
                s = world;
                if quiet {
                    converged = true;
                    break;
                }
            }
            assert!(converged, "seed {seed} did not converge");
            for d in &s.deployments {
                let owned = s.owned_pods(d);
                assert_eq!(
                    d.status.replicas,
                    owned.len() as u64,
                    "seed {seed}: {} status.replicas",
                    d.metadata.name
                );
                assert_eq!(
                    d.status.ready_replicas,
                    owned.iter().filter(|p| p.status.ready).count() as u64,
                    "seed {seed}: {} status.readyReplicas",
                    d.metadata.name
                );
            }

            // At quiescence every Deployment whose dependencies are Ready has
            // exactly `replicas` live Pods, and they are all Ready if a node lives.
            let any_live = node_names.iter().any(|n| !crashed.contains(n));
            for d in &s.deployments {
                let name = &d.metadata.name;
                let owned = s.owned_pods(d);
                assert!(owned.iter().all(|p| s.pod_live(p)), "seed {seed}: dead pod");
                // A rollout parked for lack of a live Node may hold one surge Pod.
                let surge = usize::from(s.rolling_out(d));
                assert!(
                    owned.len() <= d.spec.replicas as usize + surge,
                    "seed {seed}"
                );
                if oracle_deps_ready(&s, d) {
                    if any_live || surge == 0 {
                        assert_eq!(owned.len(), d.spec.replicas as usize, "seed {seed}: {name}");
                    }
                    if any_live {
                        assert!(owned.iter().all(|p| p.status.ready), "seed {seed}: {name}");
                        assert!(
                            owned.iter().all(|p| pod_matches_template(p, d)),
                            "seed {seed}: {name} rolled out"
                        );
                    }
                }
            }
            for n in &s.nodes {
                assert_eq!(
                    n.status.ready,
                    !crashed.contains(&n.metadata.name),
                    "seed {seed}"
                );
            }
        }
    }

    /// Test-side restatement of dependency readiness, written against the raw
    /// fields (the random test gives each Deployment's Pods the distinct label app=<name>
    /// and generated names, so app=<name> identifies the owner even when selectors overlap).
    fn oracle_deps_ready(s: &State, d: &Deployment) -> bool {
        let node_ok = |n: &str| {
            s.nodes
                .iter()
                .any(|x| x.metadata.name == n && x.status.ready)
                && s.leases
                    .get(n)
                    .is_some_and(|&t| s.now_ms < t + s.lease_ttl_ms)
        };
        d.metadata.depends_on.iter().all(|dep| match dep.kind {
            Kind::Node => node_ok(&dep.name),
            Kind::Deployment => s.deployments.iter().any(|x| {
                x.metadata.name == dep.name
                    && s.pods
                        .iter()
                        .filter(|p| {
                            p.metadata.labels.get("app") == Some(&dep.name)
                                && p.status.ready
                                && matches!(p.status.phase, PodPhase::Pending | PodPhase::Running)
                                && p.spec.node_name.as_deref().is_none_or(node_ok)
                        })
                        .count() as i64
                        >= x.spec.replicas
            }),
            Kind::Pod | Kind::Lease | Kind::Volume | Kind::VolumeClaim => {
                unreachable!("not generated")
            }
        })
    }
}
