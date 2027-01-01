//! fleetr-sim chaos test for the real Deployment reconcile path
//! (fleetr-project/fleetr-ctrl#54).
//!
//! Two controller actors poll a fake API store actor for a snapshot, run
//! this crate's real [`fleetr_ctrl::reconcile`] on it, and send every
//! resulting [`Action`] back to the store as its own message, so actions
//! can be dropped, duplicated, reordered and partitioned like any other
//! traffic. A third actor plays the agent: it reports Pods Running/Ready.
//!
//! The store is the only durable actor and models the API semantics the
//! reconciler relies on: objects carry a uid, a resourceVersion and a
//! create_revision, every write bumps the store revision, and a create
//! whose name is already taken conflicts and is dropped. That last rule
//! is load-bearing: `reconcile` names created Pods deterministically
//! (`<deployment>-<smallest unused index>`), so two controllers working
//! from the same stale snapshot propose the *same* names and the store
//! admits each name once.
//!
//! Bound asserted after every simulator step: live Pods owned by the
//! Deployment never exceed `replicas + 1` (4), and exactly `replicas`
//! after healing. The template never changes in this test, so no Pod is
//! ever outdated and the rolling-update surge of one (reconcile rule 5)
//! never applies; outside a rollout `reconcile` creates only up to
//! `replicas` live Pods in its snapshot, and the deterministic names
//! plus name-unique create stop two controllers (or one controller's
//! duplicated actions) from landing more than that. The `+ 1` is the
//! accepted transient surplus under deletion churn (fleetr-ctrl#56,
//! option (b)): the agent reports `web-1` Failed once, the failed Pod
//! is deleted and replaced (`web-3`), and a stale controller snapshot
//! taken after the deletion but before the replacement proposes the
//! freed name `web-1` again; that delayed create can land as a fourth
//! live Pod. There is no create precondition in the API to reject it
//! (adding one is fleetr-api/fleetr-store work, outside this crate),
//! so the surplus is documented as accepted behaviour in the reconcile
//! docs: it is bounded by the one failed Pod, the next reconcile pass
//! deletes it (rule 3), and the Deployment converges to exactly
//! `replicas`. The test asserts the surplus really occurs in some seed
//! (maximum live count reaches `replicas + 1`), so the bound is not
//! vacuous, and that the Failed injection lands exactly once per seed.
//! The generated name is also the replica identity the reconciler
//! assigns, so the checker additionally asserts no two live Pods share a
//! name or a uid. A dead Pod awaiting deletion is not live and does not
//! count, matching `reconcile`'s own definition.
//!
//! After the chaos phase the faults stop, the partition heals, every
//! actor restarts, and the Deployment must converge to exactly
//! `replicas` live, Running, Ready Pods with a matching status.
//!
//! Scope note: exactly one Pod fails in this scenario, so the surplus
//! above is at most one. Repeated failures could each free a name a
//! stale create reuses; bounding that stricter case is the create
//! precondition discussed in the reconcile docs, not modelled here.
//!
//! The test can fail: with the store's name-uniqueness removed
//! (`unique_names: false`, a create that blindly inserts a second Pod
//! under an existing name), the two controllers' duplicate creates land
//! and the per-step checker trips on the bound. That mutant was verified
//! locally and is not committed; flip `unique_names` to `false` in
//! `cluster` to reproduce it. A planner that ignored existing Pods would
//! trip the same bound through the same duplicate names.

use fleetr_api::types::{
    Container, Deployment, DeploymentSpec, Kind, Node, ObjectMeta, Pod, PodPhase, PodSpec,
    PodTemplate,
};
use fleetr_ctrl::{reconcile, Action, State};
use fleetr_sim::{Faults, Input, Node as SimNode, NodeId, Sim, Stats, Time};
use std::collections::{BTreeMap, BTreeSet};

const STORE: NodeId = 0;
const REPLICAS: usize = 3;

#[derive(Clone, Debug)]
enum Msg {
    /// Controller/agent -> store: send me a snapshot.
    SnapshotRequest,
    /// Store -> requester: the objects as of now (possibly stale by the
    /// time the requester acts on them; that is the point).
    Snapshot {
        // Boxed: Deployment grew past clippy's large-enum-variant
        // threshold when status.rollback landed (fleetr-api#149).
        deployment: Box<Deployment>,
        pods: Vec<Pod>,
        nodes: Vec<Node>,
    },
    /// Controller -> store: one decision from `reconcile`.
    Apply(Box<Action>),
    /// Agent -> store: this Pod incarnation is Running and Ready.
    ReportReady { name: String, uid: String },
    /// Agent -> store: this Pod incarnation Failed (one-shot injection).
    ReportFailed { name: String, uid: String },
}

/// Fake API store: the only durable actor. `unique_names` is the
/// create-conflict rule; it is always `true` in the committed test.
#[derive(Clone)]
struct Store {
    deployment: Deployment,
    pods: Vec<Pod>,
    nodes: Vec<Node>,
    revision: u64,
    unique_names: bool,
    create_successes: u64,
    create_conflicts: u64,
    failed_reports: u64,
}

impl Store {
    fn next_revision(&mut self) -> u64 {
        self.revision += 1;
        self.revision
    }

    fn apply(&mut self, action: Action) {
        match action {
            Action::CreatePod(mut pod) => {
                if self.unique_names
                    && self
                        .pods
                        .iter()
                        .any(|p| p.metadata.name == pod.metadata.name)
                {
                    // Already exists: the duplicate create conflicts and
                    // is dropped, exactly as a real caller must
                    // re-snapshot rather than retry the same create.
                    self.create_conflicts += 1;
                    return;
                }
                let revision = self.next_revision();
                pod.metadata.resource_version = revision;
                pod.metadata.create_revision = revision;
                pod.metadata.uid = format!("uid-{}-{revision}", pod.metadata.name);
                self.pods.push(pod);
                self.create_successes += 1;
            }
            Action::DeletePod { name } => {
                if let Some(index) = self.pods.iter().position(|p| p.metadata.name == name) {
                    self.pods.remove(index);
                    self.next_revision();
                }
            }
            Action::UpdateDeploymentStatus { name, status } => {
                if name == self.deployment.metadata.name && self.deployment.status != status {
                    self.deployment.status = status;
                    let revision = self.next_revision();
                    self.deployment.metadata.resource_version = revision;
                }
            }
            // No Node lease ever expires and no analysis is supplied, so
            // reconcile must never emit these here.
            Action::MarkNodeNotReady { .. } | Action::RollbackDeployment { .. } => {
                unreachable!("unexpected action in this scenario")
            }
        }
    }

    fn report(&mut self, name: &str, uid: &str, phase: PodPhase, ready: bool) {
        // The uid pins the report to one incarnation: a delayed report
        // about a deleted Pod must not mark its same-name replacement.
        let Some(pod) = self
            .pods
            .iter_mut()
            .find(|p| p.metadata.name == name && p.metadata.uid == uid)
        else {
            return;
        };
        if pod.status.phase == phase && pod.status.ready == ready {
            return;
        }
        // Terminal phases are final: a delayed or duplicated report
        // must not resurrect a Failed Pod (the agent reports the phase
        // it observes; it never un-fails a Pod).
        if matches!(pod.status.phase, PodPhase::Failed | PodPhase::Succeeded) {
            return;
        }
        if phase == PodPhase::Failed {
            self.failed_reports += 1;
        }
        pod.status.phase = phase;
        pod.status.ready = ready;
        let revision = self.revision + 1;
        self.revision = revision;
        pod.metadata.resource_version = revision;
    }
}

/// One controller replica. Stateless apart from its poll phase: a crash
/// loses nothing, matching the real controller, which re-snapshots after
/// restart (reconcile is level-triggered and keeps no memory).
struct Controller {
    /// Polls the store every 3 ticks, offset so the two replicas contend
    /// from snapshots taken at different times.
    offset: u64,
}

/// The agent: reports every Pending Pod Running/Ready, level-triggered
/// (re-sent until the snapshot shows it landed, so a dropped report is
/// retried). It also injects exactly one failure: once `web-0..web-2`
/// are all Running, it reports that incarnation of `web-1` Failed,
/// re-sent until a snapshot shows the failure landed (the target uid
/// Failed, replaced under the same name, or superseded by `web-3`).
/// The uid pin means a same-name surplus Pod is never failed again.
/// This state is the harness's fault schedule, not agent memory, so
/// `recover` preserves it across crashes and the heal-phase restart:
/// the injection is one-shot per seed however often the agent restarts.
struct Agent {
    fail_target_uid: Option<String>,
    fail_done: bool,
}

enum Actor {
    Store(Box<Store>),
    Controller(Controller),
    Agent(Agent),
}

struct Member {
    actor: Actor,
}

impl SimNode for Member {
    type Msg = Msg;
    type Cmd = ();

    fn handle(&mut self, now: Time, input: Input<Msg, ()>) -> Vec<(NodeId, Msg)> {
        match (&mut self.actor, input) {
            (Actor::Store(store), Input::Message { from, msg }) => match msg {
                Msg::SnapshotRequest => vec![(
                    from,
                    Msg::Snapshot {
                        deployment: Box::new(store.deployment.clone()),
                        pods: store.pods.clone(),
                        nodes: store.nodes.clone(),
                    },
                )],
                Msg::Apply(action) => {
                    let action = *action;
                    store.apply(action);
                    Vec::new()
                }
                Msg::ReportReady { name, uid } => {
                    store.report(&name, &uid, PodPhase::Running, true);
                    Vec::new()
                }
                Msg::ReportFailed { name, uid } => {
                    store.report(&name, &uid, PodPhase::Failed, false);
                    Vec::new()
                }
                Msg::Snapshot { .. } => Vec::new(),
            },
            (Actor::Controller(controller), Input::Tick) => {
                if now % 3 == controller.offset {
                    vec![(STORE, Msg::SnapshotRequest)]
                } else {
                    Vec::new()
                }
            }
            (Actor::Agent(_), Input::Tick) => {
                if now % 3 == 2 {
                    vec![(STORE, Msg::SnapshotRequest)]
                } else {
                    Vec::new()
                }
            }
            (
                Actor::Controller(_),
                Input::Message {
                    msg:
                        Msg::Snapshot {
                            deployment,
                            pods,
                            nodes,
                        },
                    ..
                },
            ) => {
                let state = State {
                    deployments: vec![*deployment],
                    pods,
                    // One Ready Node whose lease the agent keeps
                    // fresh; created Pods stay unscheduled (placement
                    // is the scheduler's job, out of scope here), so
                    // they are live while Pending.
                    leases: nodes
                        .iter()
                        .map(|n| (n.metadata.name.clone(), now))
                        .collect(),
                    nodes,
                    now_ms: now,
                    lease_ttl_ms: 1_000_000,
                    ..Default::default()
                };
                reconcile(&state)
                    .into_iter()
                    .map(|action| (STORE, Msg::Apply(Box::new(action))))
                    .collect()
            }
            (
                Actor::Agent(agent),
                Input::Message {
                    msg: Msg::Snapshot { pods, .. },
                    ..
                },
            ) => {
                let mut out: Vec<(NodeId, Msg)> = pods
                    .iter()
                    .filter(|p| p.status.phase == PodPhase::Pending)
                    .map(|p| {
                        (
                            STORE,
                            Msg::ReportReady {
                                name: p.metadata.name.clone(),
                                uid: p.metadata.uid.clone(),
                            },
                        )
                    })
                    .collect();
                if !agent.fail_done {
                    match &agent.fail_target_uid {
                        Some(uid) => {
                            let landed = pods.iter().any(|p| {
                                (p.metadata.uid == *uid && p.status.phase == PodPhase::Failed)
                                    || (p.metadata.name == "web-1" && p.metadata.uid != *uid)
                                    || p.metadata.name == "web-3"
                            });
                            if landed {
                                agent.fail_done = true;
                            } else if pods.iter().any(|p| {
                                p.metadata.uid == *uid && p.status.phase == PodPhase::Running
                            }) {
                                out.push((
                                    STORE,
                                    Msg::ReportFailed {
                                        name: "web-1".into(),
                                        uid: uid.clone(),
                                    },
                                ));
                            }
                        }
                        None => {
                            let all_running = ["web-0", "web-1", "web-2"].iter().all(|name| {
                                pods.iter().any(|p| {
                                    p.metadata.name == *name && p.status.phase == PodPhase::Running
                                })
                            });
                            if all_running {
                                let uid = pods
                                    .iter()
                                    .find(|p| p.metadata.name == "web-1")
                                    .expect("web-1 Running checked above")
                                    .metadata
                                    .uid
                                    .clone();
                                agent.fail_target_uid = Some(uid.clone());
                                out.push((
                                    STORE,
                                    Msg::ReportFailed {
                                        name: "web-1".into(),
                                        uid,
                                    },
                                ));
                            }
                        }
                    }
                }
                out
            }
            _ => Vec::new(),
        }
    }

    fn recover(&self) -> Self {
        match &self.actor {
            Actor::Store(store) => Member {
                actor: Actor::Store(store.clone()),
            },
            Actor::Controller(controller) => Member {
                actor: Actor::Controller(Controller {
                    offset: controller.offset,
                }),
            },
            Actor::Agent(agent) => Member {
                actor: Actor::Agent(Agent {
                    fail_target_uid: agent.fail_target_uid.clone(),
                    fail_done: agent.fail_done,
                }),
            },
        }
    }

    fn role(&self) -> &'static str {
        match self.actor {
            Actor::Store(_) => "store",
            Actor::Controller(_) => "controller",
            Actor::Agent(_) => "agent",
        }
    }
}

fn deployment() -> Deployment {
    let labels: BTreeMap<String, String> = [("app".to_string(), "web".to_string())]
        .into_iter()
        .collect();
    Deployment {
        metadata: ObjectMeta {
            name: "web".into(),
            resource_version: 10,
            create_revision: 10,
            uid: "uid-web-10".into(),
            ..Default::default()
        },
        spec: DeploymentSpec {
            replicas: REPLICAS as i64,
            selector: labels.clone(),
            template: PodTemplate {
                labels,
                spec: PodSpec {
                    containers: vec![Container {
                        name: "c".into(),
                        ..Default::default()
                    }],
                    ..Default::default()
                },
            },
            scale_to_zero: None,
            rollout: None,
        },
        ..Default::default()
    }
}

fn cluster() -> Vec<Member> {
    let mut node = Node::default();
    node.metadata.name = "n0".into();
    node.metadata.resource_version = 1;
    node.metadata.create_revision = 1;
    node.metadata.uid = "uid-n0-1".into();
    node.status.ready = true;
    let store = Store {
        deployment: deployment(),
        pods: Vec::new(),
        nodes: vec![node],
        revision: 100,
        unique_names: true,
        create_successes: 0,
        create_conflicts: 0,
        failed_reports: 0,
    };
    vec![
        Member {
            actor: Actor::Store(Box::new(store)),
        },
        Member {
            actor: Actor::Controller(Controller { offset: 0 }),
        },
        Member {
            actor: Actor::Controller(Controller { offset: 1 }),
        },
        Member {
            actor: Actor::Agent(Agent {
                fail_target_uid: None,
                fail_done: false,
            }),
        },
    ]
}

fn store(sim: &Sim<Member>) -> &Store {
    match &sim.node(STORE).actor {
        Actor::Store(store) => store,
        _ => unreachable!("member 0 is the store"),
    }
}

/// Live owned Pods, by `reconcile`'s definition: Pending or Running and
/// either unscheduled or bound to the (live) Node.
fn live_pods(store: &Store) -> Vec<&Pod> {
    store
        .pods
        .iter()
        .filter(|p| {
            p.metadata
                .owner
                .as_ref()
                .is_some_and(|o| o.kind == Kind::Deployment && o.name == "web")
                && matches!(p.status.phase, PodPhase::Pending | PodPhase::Running)
                && p.spec
                    .node_name
                    .as_deref()
                    .is_none_or(|n| store.nodes.iter().any(|node| node.metadata.name == n))
        })
        .collect()
}

/// Per-step invariant checker: the bound from the module docs, plus no
/// two live Pods claiming the same replica identity (generated name) or
/// uid, and every live Pod owned by the current Deployment incarnation.
/// Highest live count the per-step checker has seen, across seeds.
/// The test asserts it reaches `REPLICAS + 1`: the transient surplus
/// really happens, so the documented bound is exercised, not vacuous.
static MAX_LIVE: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

fn check(sim: &Sim<Member>) -> Result<(), String> {
    let store = store(sim);
    let live = live_pods(store);
    MAX_LIVE.fetch_max(live.len(), std::sync::atomic::Ordering::Relaxed);
    if live.len() > REPLICAS + 1 {
        return Err(format!(
            "{} live Pods owned by web exceed replicas+1={}: {:?}",
            live.len(),
            REPLICAS + 1,
            live.iter().map(|p| &p.metadata.name).collect::<Vec<_>>()
        ));
    }
    let mut names = BTreeSet::new();
    let mut uids = BTreeSet::new();
    for pod in &live {
        if !names.insert(&pod.metadata.name) {
            return Err(format!(
                "two live Pods claim replica identity {}",
                pod.metadata.name
            ));
        }
        if !uids.insert(&pod.metadata.uid) {
            return Err(format!("two live Pods share uid {}", pod.metadata.uid));
        }
        let owner = pod
            .metadata
            .owner
            .as_ref()
            .expect("live_pods filters owner");
        if owner.incarnation < store.deployment.metadata.create_revision {
            return Err(format!(
                "live Pod {} owned by stale incarnation {}",
                pod.metadata.name, owner.incarnation
            ));
        }
    }
    Ok(())
}

#[test]
fn two_controllers_bound_surplus_under_chaos_and_deletion_churn() {
    let mut total = Stats::default();
    let mut conflicts = 0u64;
    let mut failed = 0u64;
    for seed in 0..150 {
        let mut sim = Sim::new(cluster(), seed, Faults::CHAOS);
        assert_eq!(sim.ids_with_role("controller").len(), 2, "seed {seed}");
        sim.run_checked(300, check)
            .unwrap_or_else(|violation| panic!("seed {seed} chaos phase: {violation}"));
        let stats = sim.stats();
        total.delivered += stats.delivered;
        total.dropped += stats.dropped;
        total.duplicated += stats.duplicated;
        total.reordered += stats.reordered;
        total.partitions += stats.partitions;
        total.crashes += stats.crashes;
        total.restarts += stats.restarts;

        // Heal: no faults, no partition, everyone restarted. The
        // controllers keep polling, so the Deployment must converge to
        // exactly `replicas` live Pods.
        sim.faults = Faults::NONE;
        sim.heal();
        for id in 0..4 {
            sim.restart(id);
        }
        sim.run_checked(200, check)
            .unwrap_or_else(|violation| panic!("seed {seed} heal phase: {violation}"));

        let store = store(&sim);
        conflicts += store.create_conflicts;
        failed += store.failed_reports;
        let live = live_pods(store);
        assert_eq!(
            live.len(),
            REPLICAS,
            "seed {seed}: converged to exactly replicas live Pods, store has {:?}",
            store
                .pods
                .iter()
                .map(|p| (p.metadata.name.as_str(), p.status.phase))
                .collect::<Vec<_>>()
        );
        assert!(
            live.iter()
                .all(|p| p.status.phase == PodPhase::Running && p.status.ready),
            "seed {seed}: every live Pod Running and Ready after healing"
        );
        assert_eq!(
            store.pods.len(),
            REPLICAS,
            "seed {seed}: no dead Pod left undeleted after healing"
        );
        assert_eq!(
            store.deployment.status.replicas, REPLICAS as u64,
            "seed {seed}: status replicas"
        );
        assert_eq!(
            store.deployment.status.ready_replicas, REPLICAS as u64,
            "seed {seed}: status readyReplicas"
        );
        assert!(
            store.create_successes >= REPLICAS as u64,
            "seed {seed}: Pods were actually created"
        );
    }
    // The sweep is not vacuous: faults really happened, the two
    // controllers really contended (duplicate creates conflicted).
    assert!(total.dropped > 0, "no message was ever dropped: {total:?}");
    assert!(
        total.duplicated > 0,
        "no message was ever duplicated: {total:?}"
    );
    assert!(total.reordered > 0, "no message ever reordered: {total:?}");
    assert!(
        total.partitions > 0,
        "no partition ever happened: {total:?}"
    );
    assert!(total.crashes > 0, "no actor ever crashed: {total:?}");
    assert!(total.restarts > 0, "no actor ever restarted: {total:?}");
    assert!(
        conflicts > 0,
        "no create ever conflicted, so name-uniqueness was never exercised"
    );
    assert_eq!(
        failed, 150,
        "the one-shot Failed injection landed exactly once per seed"
    );
    assert_eq!(
        MAX_LIVE.load(std::sync::atomic::Ordering::Relaxed),
        REPLICAS + 1,
        "the transient surplus (replicas + 1 live Pods) really occurred          in some seed, so the documented bound is not vacuous"
    );
}
