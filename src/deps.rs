//! Diagnosis of a broken `dependsOn` graph.
//!
//! [`reconcile`](crate::reconcile) keeps a Deployment with an unknown or cyclic
//! dependency blocked forever without saying why. [`dependency_problems`] is the
//! pure explanation: it never changes what reconcile does.

use crate::reconcile::State;
use fleetr_api::types::{validate_dependencies, Kind, ObjectMeta, Reason};

/// What is wrong with one `dependsOn` entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProblemKind {
    /// The target is not in the snapshot.
    UnknownTarget { kind: Kind, name: String },
    /// The entry closes a cycle; steps are `Kind/name`, the first repeated at the end.
    Cycle(Vec<String>),
    /// The object depends on itself.
    SelfDependency,
    /// Two objects of the snapshot share a kind and name (`index` is 0).
    Duplicate,
}

/// A problem found at `object`'s `metadata.dependsOn[index]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DependencyProblem {
    pub object_kind: Kind,
    pub object: String,
    pub index: usize,
    pub problem: ProblemKind,
}

/// Unknown references, cycles, self-dependencies and duplicate identities among
/// the Deployments, Pods, Nodes, Services, Ingresses, Volumes and VolumeClaims of `s`, in a
/// deterministic order (self-dependencies, then fleetr-api's report order).
///
/// It judges the snapshot it is given: a target absent from `s` is reported
/// unknown, even if it exists in the store. Leases carry no metadata in
/// [`State`], so a `dependsOn` on a Lease is reported unknown as well.
pub fn dependency_problems(s: &State) -> Vec<DependencyProblem> {
    let mut objects: Vec<(Kind, &ObjectMeta)> = Vec::new();
    objects.extend(
        s.deployments
            .iter()
            .map(|o| (Kind::Deployment, &o.metadata)),
    );
    objects.extend(s.pods.iter().map(|o| (Kind::Pod, &o.metadata)));
    objects.extend(s.nodes.iter().map(|o| (Kind::Node, &o.metadata)));
    objects.extend(s.services.iter().map(|o| (Kind::Service, &o.metadata)));
    objects.extend(s.ingresses.iter().map(|o| (Kind::Ingress, &o.metadata)));
    objects.extend(s.volumes.iter().map(|o| (Kind::Volume, &o.metadata)));
    objects.extend(
        s.volume_claims
            .iter()
            .map(|o| (Kind::VolumeClaim, &o.metadata)),
    );

    let mut out = Vec::new();
    // fleetr-api skips self-edges (its per-object validate() reports them).
    for &(kind, m) in &objects {
        for (i, d) in m.depends_on.iter().enumerate() {
            if d.kind == kind && d.name == m.name {
                out.push(DependencyProblem {
                    object_kind: kind,
                    object: m.name.clone(),
                    index: i,
                    problem: ProblemKind::SelfDependency,
                });
            }
        }
    }
    out.sort_by(|a, b| {
        (a.object_kind, &a.object, a.index).cmp(&(b.object_kind, &b.object, b.index))
    });

    let Err(errors) = validate_dependencies(objects) else {
        return out;
    };
    for e in errors {
        let Some((id, rest)) = e.path.split_once('.') else {
            // `<Kind>/<name>` alone is a duplicate identity.
            if let (Reason::Duplicate(_), Some((k, n))) = (&e.reason, e.path.split_once('/')) {
                if let Some(object_kind) = kind_of(k) {
                    out.push(DependencyProblem {
                        object_kind,
                        object: n.to_string(),
                        index: 0,
                        problem: ProblemKind::Duplicate,
                    });
                }
            }
            continue;
        };
        let (Some((k, n)), Some(index)) = (id.split_once('/'), index_of(rest)) else {
            continue;
        };
        let Some(object_kind) = kind_of(k) else {
            continue;
        };
        let problem = match e.reason {
            Reason::UnknownReference { kind, name } => ProblemKind::UnknownTarget { kind, name },
            Reason::Cycle(steps) => ProblemKind::Cycle(steps),
            _ => continue,
        };
        out.push(DependencyProblem {
            object_kind,
            object: n.to_string(),
            index,
            problem,
        });
    }
    out
}

/// `metadata.dependsOn[3]` -> 3.
fn index_of(rest: &str) -> Option<usize> {
    rest.strip_prefix("metadata.dependsOn[")?
        .strip_suffix(']')?
        .parse()
        .ok()
}

fn kind_of(s: &str) -> Option<Kind> {
    [
        Kind::Node,
        Kind::Pod,
        Kind::Deployment,
        Kind::Service,
        Kind::Ingress,
        Kind::Lease,
        Kind::Volume,
        Kind::VolumeClaim,
        Kind::Role,
        Kind::Binding,
    ]
    .into_iter()
    .find(|k| format!("{k:?}") == s)
}

#[cfg(test)]
mod tests {
    use super::*;
    use fleetr_api::types::{
        AccessMode, Condition, DependsOn, Deployment, DeploymentSpec, DeploymentStatus, Node,
        NodeSpec, NodeStatus, Pod, PodSpec, PodTemplate, Volume, VolumeClaim, VolumeClaimSpec,
        VolumeSpec,
    };
    use std::collections::BTreeMap;

    fn dep(kind: Kind, name: &str) -> DependsOn {
        DependsOn {
            kind,
            name: name.into(),
            condition: Condition::Ready,
        }
    }

    fn deployment(name: &str, deps: Vec<DependsOn>) -> Deployment {
        Deployment {
            metadata: ObjectMeta {
                name: name.into(),
                depends_on: deps,
                ..Default::default()
            },
            spec: DeploymentSpec {
                replicas: 1,
                scale_to_zero: None,
                rollout: None,
                selector: BTreeMap::new(),
                template: PodTemplate {
                    labels: BTreeMap::new(),
                    spec: PodSpec::default(),
                },
            },
            status: DeploymentStatus::default(),
        }
    }

    fn state(deployments: Vec<Deployment>) -> State {
        State {
            deployments,
            ..Default::default()
        }
    }

    fn node(name: &str) -> Node {
        Node {
            metadata: ObjectMeta {
                name: name.into(),
                ..Default::default()
            },
            spec: NodeSpec::default(),
            status: NodeStatus {
                ready: true,
                ..Default::default()
            },
        }
    }

    #[test]
    fn valid_graph_has_no_problems() {
        let mut s = state(vec![
            deployment("db", vec![dep(Kind::Node, "n1")]),
            deployment("web", vec![dep(Kind::Deployment, "db")]),
        ]);
        s.nodes.push(node("n1"));
        assert_eq!(dependency_problems(&s), []);
    }

    #[test]
    fn unknown_target_names_object_and_target() {
        let s = state(vec![deployment(
            "web",
            vec![dep(Kind::Node, "n1"), dep(Kind::Deployment, "dbb")],
        )]);
        assert_eq!(
            dependency_problems(&s),
            [
                DependencyProblem {
                    object_kind: Kind::Deployment,
                    object: "web".into(),
                    index: 0,
                    problem: ProblemKind::UnknownTarget {
                        kind: Kind::Node,
                        name: "n1".into()
                    },
                },
                DependencyProblem {
                    object_kind: Kind::Deployment,
                    object: "web".into(),
                    index: 1,
                    problem: ProblemKind::UnknownTarget {
                        kind: Kind::Deployment,
                        name: "dbb".into()
                    },
                },
            ]
        );
    }

    #[test]
    fn two_deployment_cycle_is_reported_once() {
        let s = state(vec![
            deployment("a", vec![dep(Kind::Deployment, "b")]),
            deployment("b", vec![dep(Kind::Deployment, "a")]),
        ]);
        let p = dependency_problems(&s);
        assert_eq!(p.len(), 1, "{p:?}");
        assert_eq!(p[0].object_kind, Kind::Deployment);
        assert_eq!(p[0].object, "b");
        assert_eq!(p[0].index, 0);
        assert_eq!(
            p[0].problem,
            ProblemKind::Cycle(vec![
                "Deployment/a".into(),
                "Deployment/b".into(),
                "Deployment/a".into()
            ])
        );
    }

    #[test]
    fn self_dependency_and_duplicate_are_reported() {
        let s = state(vec![
            deployment("a", vec![dep(Kind::Node, "n1"), dep(Kind::Deployment, "a")]),
            deployment("a", vec![]),
        ]);
        let p = dependency_problems(&s);
        assert!(
            p.iter().any(|x| x.object == "a"
                && x.index == 1
                && x.problem == ProblemKind::SelfDependency),
            "{p:?}"
        );
        assert!(
            p.iter().any(|x| x.problem == ProblemKind::Duplicate),
            "{p:?}"
        );
    }

    fn pod(name: &str) -> Pod {
        Pod {
            metadata: ObjectMeta {
                name: name.into(),
                ..Default::default()
            },
            spec: PodSpec::default(),
            status: Default::default(),
        }
    }

    fn volume(name: &str, deps: Vec<DependsOn>) -> Volume {
        Volume {
            metadata: ObjectMeta {
                name: name.into(),
                depends_on: deps,
                ..Default::default()
            },
            spec: VolumeSpec {
                size_bytes: 1,
                replicas: 1,
                access_mode: AccessMode::ReadWriteOnce,
                nodes: None,
            },
            status: Default::default(),
        }
    }

    fn claim(name: &str, deps: Vec<DependsOn>) -> VolumeClaim {
        VolumeClaim {
            metadata: ObjectMeta {
                name: name.into(),
                depends_on: deps,
                ..Default::default()
            },
            spec: VolumeClaimSpec {
                size_bytes: 1,
                access_mode: AccessMode::ReadWriteOnce,
                volume_name: None,
            },
        }
    }

    fn unknown(kind: Kind, name: &str, index: usize) -> DependencyProblem {
        DependencyProblem {
            object_kind: Kind::Deployment,
            object: "web".into(),
            index,
            problem: ProblemKind::UnknownTarget {
                kind,
                name: name.into(),
            },
        }
    }

    #[test]
    fn pods_volumes_and_claims_are_part_of_the_snapshot() {
        let deps = || {
            vec![
                dep(Kind::Pod, "p"),
                dep(Kind::Volume, "data"),
                dep(Kind::VolumeClaim, "pvc"),
            ]
        };
        let mut s = state(vec![deployment("web", deps())]);
        assert_eq!(
            dependency_problems(&s),
            [
                unknown(Kind::Pod, "p", 0),
                unknown(Kind::Volume, "data", 1),
                unknown(Kind::VolumeClaim, "pvc", 2),
            ]
        );
        s.pods.push(pod("p"));
        s.volumes.push(volume("data", vec![]));
        s.volume_claims.push(claim("pvc", vec![]));
        assert_eq!(dependency_problems(&s), []);
    }

    #[test]
    fn cross_kind_cycle_through_volume_and_claim() {
        let mut s = State::default();
        s.volumes
            .push(volume("data", vec![dep(Kind::VolumeClaim, "pvc")]));
        s.volume_claims
            .push(claim("pvc", vec![dep(Kind::Volume, "data")]));
        let p = dependency_problems(&s);
        assert_eq!(p.len(), 1, "{p:?}");
        assert!(
            matches!(&p[0].problem, ProblemKind::Cycle(c) if c.len() == 3),
            "{p:?}"
        );
        assert!(
            ["Volume", "VolumeClaim"].contains(&format!("{:?}", p[0].object_kind).as_str()),
            "{p:?}"
        );
    }
}
