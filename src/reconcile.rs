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
//!    Node: live; Service: cluster IP allocated and at least one endpoint Pod
//!    live and ready; Ingress: every rule's backend Service Ready on the
//!    named port; Volume: replica chain set and fully live and, once
//!    replica reporting is active (see `volume_ready`), reported in sync;
//!    VolumeClaim:
//!    bound to a Ready Volume). Scale-to-zero exception (rule 8,
//!    docs/scale-to-zero.md section 5): an opted-in Deployment recorded
//!    asleep is Ready for gating, as is a Service whose unambiguous
//!    backend is asleep (and an Ingress fronting only such Services);
//!    creating dependents never wakes the dependency. Scale-down and
//!    cleanup are never gated.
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
//! 6. Ownership and garbage collection. A Pod `reconcile` creates records its
//!    owner (`metadata.owner`: Deployment name plus an incarnation, the
//!    Deployment's `resource_version` at creation). A Pod with a recorded owner
//!    belongs to that Deployment and to no other, whatever its labels. It is
//!    deleted, regardless of phase or Node, when the Deployment no longer exists
//!    (orphan) or when it is a previous same-name incarnation (stale: its
//!    incarnation is older than the Deployment's `metadata.create_revision`;
//!    a `create_revision` of 0 means unknown, not read from the store, and is
//!    never judged stale). A
//!    stale Pod never counts toward replicas, readiness or `dependsOn`. A Pod
//!    with no recorded owner (legacy, or made by hand) is still matched to a
//!    Deployment by selector and name while one exists, and never collected;
//!    a legacy Pod whose generated name matches two Deployments equally
//!    strongly (both truncated to the same prefix) is matched to neither,
//!    so neither adopts, counts, or deletes it.
//!    These deletes come after the Node marks and before every Deployment's
//!    actions, ordered by Pod name.
//! 7. A Deployment's `status` mirrors what is observed *now*: `replicas` is the
//!    number of live owned Pods and `readyReplicas` the live owned Pods that
//!    are Ready (the same `pod_live` test as above, so a dead Pod awaiting
//!    deletion does not count). An [`Action::UpdateDeploymentStatus`] is
//!    emitted only when the computed status differs from `status`, so a
//!    steady cluster produces no writes.
//! 8. Scale-to-zero (docs/scale-to-zero.md in fleetr, fleetr-ctrl#28). An
//!    opted-in Deployment's effective target replaces `spec.replicas` in
//!    every rule above: `0` while asleep or after an idle window with fresh
//!    activity reports, `wakeReplicas` from a wake until one idle window
//!    after it first becomes ready (warm-up and cooldown in one), and
//!    `spec.replicas` otherwise. Missing or stale activity data fails
//!    awake: it never scales a Deployment down and never wakes one. The
//!    sleep/wake timestamps live in `status` (rule 7's write), so the state
//!    machine is still a pure function of [`State`] plus `now_ms` and
//!    survives controller restarts. Scale-down deletes through the surplus
//!    path, ungated by `dependsOn`; scale-up, wake included, stays gated.
//! 9. Metrics-driven rollback (fleetr-ctrl#41). For a Deployment the caller
//!    supplies a [`RolloutAnalysisInput`] for, each pass feeds the verdict
//!    to `rollback::decide_rollback` (a rollout is in progress while
//!    outdated live Pods exist, rule 5). `Pause` parks the rollout: no
//!    creates or deletes advance it, so insufficient data claims neither
//!    progress nor rollback. `Rollback` also parks it and emits exactly
//!    one [`Action::RollbackDeployment`] per rollout revision, naming the
//!    previous revision/template the caller supplied; later verdicts for
//!    that revision neither re-emit it nor resume the rollout, and a new
//!    revision resets analysis. Dead-Pod cleanup (rule 2) and the status
//!    write (rule 7) are never parked. Callers supplying analysis must use
//!    [`reconcile_with_analysis`] and persist the returned
//!    `RollbackState`s, or the exactly-once guarantee does not survive
//!    across ticks.
//! 10. Transient surplus under deletion churn is accepted behaviour
//!     (fleetr-ctrl#56, option (b)). Created Pod names are deterministic
//!     (`<deployment>-<smallest unused index>`), and the API has no
//!     create precondition, so a controller working from a stale
//!     snapshot taken after a failed Pod was deleted but before its
//!     replacement landed can propose the freed name again; that delayed
//!     create then lands as one live Pod above `replicas`. The surplus
//!     is bounded by the number of Pods deleted in the churn window
//!     (one in the sim test, `tests/sim.rs`, which asserts the
//!     `replicas + 1` bound after every step with a one-shot Failed
//!     injection and exact convergence to `replicas` after healing),
//!     and the next pass deletes it through rule 3. A strict `replicas`
//!     bound would need a create precondition (for example an expected
//!     owner resourceVersion or a live-count guard) in fleetr-api /
//!     fleetr-store, outside this crate; until that exists, callers
//!     must not assume live Pods never exceed `replicas` while Pods
//!     are being deleted and replaced.

use crate::rollback::{
    decide_rollback, AnalysisVerdict, RollbackConfig, RollbackDecision, RollbackInput,
    RollbackState,
};
use fleetr_api::types::{
    Deployment, DeploymentStatus, Ingress, Kind, Node, ObjectMeta, OwnerRef, Pod, PodPhase,
    PodTemplate, Service, Volume, VolumeClaim,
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
    pub services: Vec<Service>,
    pub ingresses: Vec<Ingress>,
    /// Last lease renewal time per Node name, on the caller's clock (ms).
    pub leases: BTreeMap<String, u64>,
    pub now_ms: u64,
    /// A lease renewed at `t` is fresh while `now_ms < t + lease_ttl_ms`.
    pub lease_ttl_ms: u64,
    /// Scale-to-zero activity inputs per Deployment name, aggregated by the
    /// caller from the agents' per-Service reports (docs/scale-to-zero.md
    /// section 2 in fleetr; fleetr#141 produces them). A Deployment missing
    /// here has no activity data, which fails awake and never wakes.
    pub activity: BTreeMap<String, ScaleToZeroInput>,
    /// Rollout-analysis inputs per Deployment name (rule 9). A Deployment
    /// missing here is not analysed and reconciles exactly as before.
    pub analysis: BTreeMap<String, RolloutAnalysisInput>,
}

/// What the caller knows about one Deployment's in-progress rollout
/// analysis (rule 9): the current verdict plus the persisted decision
/// state. The caller produces the verdict (mapping fleetr-metrics'
/// `Verdict`, see `rollback` module docs) and records the previous
/// revision/template before the rollout starts, for example from its
/// revision history; `reconcile` cannot invent either, because `State`
/// carries only the current Deployment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RolloutAnalysisInput {
    /// Rollout revision under analysis, stable for the whole rollout
    /// (for example the store revision of the template change). It must
    /// not be the Deployment's latest `resource_version`, which status
    /// writes bump; a changed revision resets analysis, including a
    /// sticky rollback decision.
    pub revision: u64,
    /// The revision `previous_template` came from, when known. Carried
    /// into the rollback action so the caller can log and audit the
    /// target; `previous_template` is what actually gets restored.
    pub previous_revision: Option<u64>,
    /// Template to restore on rollback. `None` means the caller cannot
    /// name a target yet: a decided rollback then parks the rollout
    /// without emitting an action (and without consuming the
    /// exactly-once emission) until a template is supplied.
    pub previous_template: Option<PodTemplate>,
    /// The latest analysis verdict for this rollout.
    pub verdict: AnalysisVerdict,
    /// Sustained-breach parameters for `decide_rollback`.
    pub config: RollbackConfig,
    /// Decision state persisted by the caller between ticks, as returned
    /// by [`reconcile_with_analysis`] on the previous tick.
    pub state: RollbackState,
}

/// What the caller knows about one Deployment's Service traffic.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ScaleToZeroInput {
    /// Latest accepted connection across the Deployment's Services in fresh
    /// reports, or `None` when no fresh report has ever seen one. This —
    /// never the idle baseline — is what wakes an asleep Deployment.
    pub last_activity_ms: Option<u64>,
    /// Idle-since time: `max(last_activity_ms, latest observedSinceMs)`
    /// over fresh reports, so absence of connections is only proven for the
    /// interval every current reporter was watching. `None` when unknown.
    pub idle_since_ms: Option<u64>,
    /// Whether fresh reports cover the Deployment's Services at all.
    /// Scale-down requires this positive evidence; stale or missing
    /// reports are never idle.
    pub fresh_reports: bool,
}

/// A write the caller should perform against the API server.
// `CreatePod` carries a whole `Pod`, which grew past clippy's size threshold
// when `PodStatus` gained `container_statuses`. Actions are transient values
// consumed by the caller after each reconcile pass, so boxing the Pod would
// churn every caller for no measured benefit.
#[allow(clippy::large_enum_variant)]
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
    /// Set the Deployment's whole `status`: observed counts plus the
    /// scale-to-zero state (rules 7 and 8).
    UpdateDeploymentStatus {
        name: String,
        status: DeploymentStatus,
    },
    /// Restore this Deployment's `spec.template` to `template` (rule 9):
    /// the metrics-driven rollback of rollout revision `from_revision`
    /// back to `to_revision`. Emitted exactly once per rollout revision;
    /// applying it is a normal Deployment write, after which the caller
    /// supplies the new revision and analysis resets.
    RollbackDeployment {
        name: String,
        from_revision: u64,
        to_revision: Option<u64>,
        template: PodTemplate,
    },
}

/// Compute the actions for one reconcile pass. Output order is deterministic:
/// Node marks (by name), then garbage-collection deletes (by Pod name, rule 6),
/// then per Deployment (by name) deletes, then creates, then the status update.
///
/// Callers that supply [`State::analysis`] must use
/// [`reconcile_with_analysis`] instead and persist its returned states;
/// this entry point discards them, so a rollback action could be emitted
/// again on the next tick.
pub fn reconcile(s: &State) -> Vec<Action> {
    reconcile_with_analysis(s).0
}

/// [`reconcile`] plus the next rollout-analysis state per Deployment name
/// (rule 9). The returned map covers every name in [`State::analysis`]:
/// Deployments absent from `s.deployments` keep their input state
/// unchanged. The caller persists the map and feeds each state back in
/// the next tick's [`RolloutAnalysisInput`]; that persistence is what
/// makes the rollback action exactly-once per rollout revision.
pub fn reconcile_with_analysis(s: &State) -> (Vec<Action>, BTreeMap<String, RollbackState>) {
    let mut actions = Vec::new();
    let mut next_analysis: BTreeMap<String, RollbackState> = BTreeMap::new();

    let mut nodes: Vec<&Node> = s.nodes.iter().collect();
    nodes.sort_by(|a, b| a.metadata.name.cmp(&b.metadata.name));
    for n in &nodes {
        if n.status.ready && s.lease_expired(&n.metadata.name) {
            actions.push(Action::MarkNodeNotReady {
                node: n.metadata.name.clone(),
            });
        }
    }

    let mut garbage: Vec<&Pod> = s.pods.iter().filter(|p| s.is_garbage(p)).collect();
    garbage.sort_by(|a, b| a.metadata.name.cmp(&b.metadata.name));
    for p in garbage {
        actions.push(Action::DeletePod {
            name: p.metadata.name.clone(),
        });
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
        let mut observed = DeploymentStatus {
            replicas: live.len() as u64,
            ready_replicas: live.iter().filter(|p| p.status.ready).count() as u64,
            // Scale-to-zero fields start from the recorded state;
            // effective_target applies the transition rules to them.
            scaled_to_zero: d.status.scaled_to_zero,
            scaled_to_zero_since_ms: d.status.scaled_to_zero_since_ms,
            awake_since_ms: d.status.awake_since_ms,
            wake_ready_since_ms: d.status.wake_ready_since_ms,
            // Persisted rollback state is controller-owned (fleetr#279
            // writes it); reconcile only carries it through so a status
            // write never erases it (fleetr-ctrl#68).
            rollback: d.status.rollback.clone(),
        };
        let want = s.effective_target(d, observed.ready_replicas, &mut observed);
        let outdated: Vec<&Pod> = live
            .iter()
            .copied()
            .filter(|p| !pod_matches_template(p, d))
            .collect();
        // Rule 9: feed the verdict to the rollback decision core. A
        // rollout is in progress while outdated live Pods exist (rule 5);
        // in steady state the decision is a no-op and nothing accumulates.
        let mut park_rollout = false;
        let mut rollback_action: Option<Action> = None;
        if let Some(input) = s.analysis.get(&d.metadata.name) {
            let (decision, mut next) = decide_rollback(
                &input.config,
                &input.state,
                &RollbackInput {
                    revision: input.revision,
                    rollout_in_progress: !outdated.is_empty(),
                    verdict: input.verdict,
                    now_ms: s.now_ms,
                },
            );
            match decision {
                RollbackDecision::Continue => {}
                RollbackDecision::Pause => park_rollout = true,
                RollbackDecision::Rollback => {
                    // Park whether or not the action can be emitted yet:
                    // a decided rollback never resumes this revision.
                    park_rollout = true;
                    if !next.rollback_action_emitted {
                        if let Some(template) = &input.previous_template {
                            rollback_action = Some(Action::RollbackDeployment {
                                name: d.metadata.name.clone(),
                                from_revision: input.revision,
                                to_revision: input.previous_revision,
                                template: template.clone(),
                            });
                            next.rollback_action_emitted = true;
                        }
                    }
                }
            }
            next_analysis.insert(d.metadata.name.clone(), next);
        }
        let mut doomed: Vec<&Pod> = Vec::new();
        let mut create = 0;
        if park_rollout {
            // Rule 9: no creates or deletes advance a paused or
            // rolling-back rollout. Dead-Pod cleanup above and the
            // status write below still happen.
        } else if outdated.is_empty() {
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
                    owner: Some(OwnerRef {
                        kind: Kind::Deployment,
                        name: d.metadata.name.clone(),
                        incarnation: d.metadata.resource_version,
                    }),
                    ..Default::default()
                },
                spec,
                status: Default::default(),
            }));
        }
        if let Some(action) = rollback_action {
            actions.push(action);
        }
        if d.status != observed {
            actions.push(Action::UpdateDeploymentStatus {
                name: d.metadata.name.clone(),
                status: observed,
            });
        }
    }
    // Analysis state for Deployments not observed this pass is preserved
    // verbatim, so persisting the returned map never loses it.
    for (name, input) in &s.analysis {
        next_analysis
            .entry(name.clone())
            .or_insert_with(|| input.state.clone());
    }
    (actions, next_analysis)
}

impl State {
    /// The effective Pod target for `d` (rule 8), applying the
    /// scale-to-zero transition rules to `status` in place. Rows are
    /// evaluated in the order of docs/scale-to-zero.md section 4, first
    /// match wins; the status set/clear rules are its section 6.
    fn effective_target(
        &self,
        d: &Deployment,
        ready_replicas: u64,
        status: &mut DeploymentStatus,
    ) -> usize {
        let replicas = d.spec.replicas.max(0) as usize;
        let Some(opt) = &d.spec.scale_to_zero else {
            // Not opted in (row 1); removing the block also resets the
            // recorded sleep/wake state (disable, section 6).
            status.scaled_to_zero = false;
            status.scaled_to_zero_since_ms = 0;
            status.awake_since_ms = 0;
            status.wake_ready_since_ms = 0;
            return replicas;
        };
        let window_ms = (opt.idle_after_seconds.max(0) as u64).saturating_mul(1000);
        // Defensive clamp: validation already requires
        // 1 <= wakeReplicas <= replicas for stored objects.
        let wake = (opt.wake_replicas.max(0) as usize).min(replicas);
        let input = self
            .activity
            .get(&d.metadata.name)
            .copied()
            .unwrap_or_default();
        // Report times in the controller's future are clamped, not trusted
        // (section 2); the force-wake label counts as activity (section 6).
        let last_activity = [input.last_activity_ms, force_wake_ms(d)]
            .into_iter()
            .flatten()
            .map(|t| t.min(self.now_ms))
            .max();

        if status.scaled_to_zero {
            // Rows 2 and 3: only activity newer than the sleep wakes.
            // Missing data, a restarted agent's never-connected baseline,
            // and stale pre-sleep reports all leave it asleep.
            if last_activity.is_some_and(|t| t > status.scaled_to_zero_since_ms) {
                status.scaled_to_zero = false;
                status.scaled_to_zero_since_ms = 0;
                status.awake_since_ms = self.now_ms;
                status.wake_ready_since_ms = 0;
                return wake;
            }
            return 0;
        }
        // First ready observation after a wake anchors warm-up/cooldown.
        if status.awake_since_ms != 0
            && status.wake_ready_since_ms == 0
            && ready_replicas >= wake as u64
        {
            status.wake_ready_since_ms = self.now_ms;
        }
        if status.awake_since_ms != 0 {
            // Row 4: awake after a wake, not yet ready. No expiry: a wake
            // whose Pods never become ready stays broken-awake at
            // wakeReplicas, never asleep and never at replicas.
            if status.wake_ready_since_ms == 0 {
                return wake;
            }
            // Row 5: within one idle window of first becoming ready.
            // Both warm-up (activity does not yet raise the target past
            // wakeReplicas) and cooldown (cannot fall back asleep).
            if self.now_ms < status.wake_ready_since_ms.saturating_add(window_ms) {
                return wake;
            }
        }
        // Row 7: fall asleep only on positive evidence — fresh reports
        // whose idle-since time is at least one window ago. A force-wake
        // newer than the idle baseline restarts the idle clock.
        let idle_since = [input.idle_since_ms, force_wake_ms(d)]
            .into_iter()
            .flatten()
            .map(|t| t.min(self.now_ms))
            .max();
        if input.fresh_reports
            && idle_since.is_some_and(|t| self.now_ms >= t.saturating_add(window_ms))
        {
            status.scaled_to_zero = true;
            status.scaled_to_zero_since_ms = self.now_ms;
            status.awake_since_ms = 0;
            status.wake_ready_since_ms = 0;
            return 0;
        }
        // Rows 6 and 8: activity inside the window, or anything unknown
        // (missing/stale reports) — fail awake at the full target.
        replicas
    }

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

    /// The Deployment that owns `p`. A recorded owner reference decides: the
    /// Deployment of that name, or none when it is gone or `p` is a previous
    /// incarnation (see [`State::is_garbage`]), or when the owner is not a Deployment.
    /// Without a recorded owner (legacy or hand-made Pods), among Deployments whose
    /// selector matches, the one whose generated-name prefix (`<deployment>-<i>`)
    /// the Pod carries, else the first by name. An exact generated-name match
    /// (the Pod name carries the whole Deployment name) beats a truncated-prefix
    /// match (the Deployment name was cut to fit the 63-char Pod name, see
    /// [`next_pod_name`]). If two or more distinct Deployments match at the
    /// strongest generated-name strength -- for example two names sharing the
    /// first 61+ chars, both truncated to the same prefix -- the Pod is
    /// ambiguous and has no owner: neither Deployment adopts, counts, or
    /// deletes it as its own. Pods created now carry an owner reference and
    /// are unaffected.
    pub(crate) fn owner(&self, p: &Pod) -> Option<&Deployment> {
        if let Some(o) = &p.metadata.owner {
            return self.live_owner(o);
        }
        let matching: Vec<&Deployment> = self
            .deployments
            .iter()
            .filter(|d| {
                !d.spec.selector.is_empty()
                    && d.spec
                        .selector
                        .iter()
                        .all(|(k, v)| p.metadata.labels.get(k) == Some(v))
            })
            .collect();
        // Generated-name matches decide before the selector-only fallback,
        // strongest first; a tie at the strongest strength is ambiguous.
        let generated: Vec<(&Deployment, GeneratedName)> = matching
            .iter()
            .filter_map(|d| generated_name(&d.metadata.name, &p.metadata.name).map(|s| (*d, s)))
            .collect();
        if let Some(strongest) = generated.iter().map(|(_, s)| *s).max() {
            let mut winners = generated
                .iter()
                .filter(|(_, s)| *s == strongest)
                .map(|(d, _)| *d);
            let winner = winners.next().expect("strongest came from a match");
            // A second distinct Deployment at the same strength makes the
            // Pod ambiguous; duplicate entries for one name do not.
            if winners.any(|d| d.metadata.name != winner.metadata.name) {
                return None;
            }
            return Some(winner);
        }
        matching.into_iter().min_by_key(|d| &d.metadata.name)
    }

    /// The Deployment `o` refers to, if it exists and `o` is of its current incarnation.
    fn live_owner(&self, o: &OwnerRef) -> Option<&Deployment> {
        if o.kind != Kind::Deployment {
            return None;
        }
        let d = self
            .deployments
            .iter()
            .find(|d| d.metadata.name == o.name)?;
        // `create_revision == 0` (unknown, not read from the store) is never
        // stale: every incarnation is >= 0.
        (o.incarnation >= d.metadata.create_revision).then_some(d)
    }

    /// `p` records a Deployment owner that is gone (orphan) or that is a previous
    /// incarnation of the Deployment's name (stale): the Pod is to be deleted.
    fn is_garbage(&self, p: &Pod) -> bool {
        p.metadata
            .owner
            .as_ref()
            .is_some_and(|o| o.kind == Kind::Deployment && self.live_owner(o).is_none())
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

    /// Healthy-asleep (docs/scale-to-zero.md section 5): opted in and
    /// recorded asleep. Both halves are required, so a forged or stale
    /// `scaledToZero` on a Deployment that never opted in grants nothing.
    fn asleep(d: &Deployment) -> bool {
        d.spec.scale_to_zero.is_some() && d.status.scaled_to_zero
    }

    /// Whether `svc`'s backend is unambiguous in the section 2 sense --
    /// exactly one opted-in Deployment's template labels are a superset
    /// of the selector -- and that Deployment is recorded asleep. An
    /// ambiguous backend (two opted-in matches) gets no exception:
    /// scale-to-zero refuses to guess which one a connection would wake.
    fn asleep_backend(&self, svc: &Service) -> bool {
        let mut matches = self.deployments.iter().filter(|d| {
            d.spec.scale_to_zero.is_some()
                && svc
                    .spec
                    .selector
                    .iter()
                    .all(|(k, v)| d.spec.template.labels.get(k) == Some(v))
        });
        matches!((matches.next(), matches.next()), (Some(d), None) if Self::asleep(d))
    }

    /// A Volume is Ready when it exists, its replica chain `spec.nodes` is set
    /// with exactly `spec.replicas` entries, every Node in the chain is live,
    /// and the volume controller's reported status (`VolumeStatus`, fleetr-api#117)
    /// says the replicas are in sync (`status.ready` with reported replicas).
    /// The chain/liveness half is re-checked rather than trusting
    /// `status.ready` alone: the status may lag the snapshot, so a chain Node
    /// that has since died still blocks.
    // shortcut: verified 2027-01-02 against fleetr's controller wiring
    // (fleetr#300): the server still supplies `NoVolumeReports`, and a pass
    // with no reports writes no Volume status at all, so a Volume's
    // `status.replicas` can stay empty forever and gating on it
    // unconditionally would park dependents forever. The empty-replicas
    // fallback therefore applies only while no Volume in the snapshot has
    // reported replicas -- proof no reporter is active. Once any Volume
    // has reported replicas, reporting is demonstrably active and an
    // empty `status.replicas` means "not yet reported", not Ready: the
    // status planner writes an entry per chain member on the next pass,
    // so the dependent parks only until that write lands. Remove the
    // fallback entirely once the server wires a real replica reporter.
    fn volume_ready(&self, name: &str) -> bool {
        let reporting_active = self.volumes.iter().any(|v| !v.status.replicas.is_empty());
        self.volumes.iter().any(|v| {
            v.metadata.name == name
                && ((v.status.ready && !v.status.replicas.is_empty())
                    || (v.status.replicas.is_empty() && !reporting_active))
                && v.spec.nodes.as_ref().is_some_and(|chain| {
                    // Defensive: fleetr-api validation already requires replicas >= 1.
                    !chain.is_empty()
                        && chain.len() as u64 == v.spec.replicas
                        && chain.iter().all(|n| self.node_live(n))
                })
        })
    }

    /// A Service is Ready when the controller has allocated its cluster IP
    /// and at least one endpoint in its status is a live, ready Pod with
    /// that endpoint's IP. The status is controller-written and may lag the
    /// snapshot, so the endpoint is re-checked against the Pods here rather
    /// than trusted: a deleted or unready endpoint Pod does not count.
    /// Exception (docs/scale-to-zero.md section 5): a Service whose
    /// unambiguous backend is recorded asleep is Ready for gating with
    /// zero endpoints -- the first connection through it wakes the
    /// backend, so dependents must not park forever.
    fn service_ready(&self, name: &str) -> bool {
        self.services.iter().any(|svc| {
            svc.metadata.name == name
                && svc.status.cluster_ip.is_some()
                && (svc.status.endpoints.iter().any(|ep| {
                    self.pods.iter().any(|p| {
                        p.metadata.name == ep.pod
                            && self.pod_live(p)
                            && p.status.ready
                            && p.status.pod_ip.as_deref() == Some(ep.ip.as_str())
                    })
                }) || self.asleep_backend(svc))
        })
    }

    /// An Ingress is Ready when it exists and every rule's backend is a
    /// Ready Service (see `service_ready`) that actually serves the rule's
    /// backend port: a rule pointing at a missing Service or a port the
    /// Service does not declare can only answer 503, so it is not Ready.
    fn ingress_ready(&self, name: &str) -> bool {
        self.ingresses.iter().any(|ing| {
            ing.metadata.name == name
                && !ing.spec.rules.is_empty()
                && ing.spec.rules.iter().all(|rule| {
                    self.service_ready(&rule.backend_service)
                        && self.services.iter().any(|svc| {
                            svc.metadata.name == rule.backend_service
                                && svc.spec.ports.iter().any(|p| p.port == rule.backend_port)
                        })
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
            // An asleep dependency satisfies the gate and creating the
            // dependent never wakes it (docs/scale-to-zero.md section 5);
            // the dependent's first connection through its Service does.
            Kind::Deployment => self.deployments.iter().any(|d| {
                d.metadata.name == dep.name && (self.deployment_ready(d) || Self::asleep(d))
            }),
            // fleetr-api validation rejects `dependsOn` targets of kind Lease, Role, or
            // Binding (none has readiness), so this is unreachable for stored objects;
            // block defensively.
            Kind::Lease | Kind::Role | Kind::Binding => false,
            Kind::Service => self.service_ready(&dep.name),
            Kind::Ingress => self.ingress_ready(&dep.name),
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

/// The `force-wake-ms` label on the Deployment itself (not the Pod
/// template, whose labels are selector identity): an operator-set
/// timestamp the controller treats as activity. A non-numeric, negative,
/// or overflowing value is ignored, not an error — a typo must not make
/// the Deployment unapplyable (docs/scale-to-zero.md section 6).
fn force_wake_ms(d: &Deployment) -> Option<u64> {
    d.metadata.labels.get("force-wake-ms")?.parse().ok()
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

/// How strongly `pod`'s name points at `deployment` as its generator.
/// `Exact` (the whole Deployment name is the prefix) beats `Truncated`
/// (only a cut-down prefix fits the 63-char Pod name).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum GeneratedName {
    Truncated,
    Exact,
}

/// `pod` has the shape [`next_pod_name`] gives `deployment`'s Pods, and
/// at what strength (see [`GeneratedName`]).
fn generated_name(deployment: &str, pod: &str) -> Option<GeneratedName> {
    let (prefix, i) = pod.rsplit_once('-')?;
    if i.is_empty() || !i.bytes().all(|b| b.is_ascii_digit()) || !deployment.starts_with(prefix) {
        return None;
    }
    if prefix.len() == deployment.len() {
        Some(GeneratedName::Exact)
    } else if pod.len() == 63 {
        Some(GeneratedName::Truncated)
    } else {
        None
    }
}

/// `pod` has the shape [`next_pod_name`] gives `deployment`'s Pods.
#[cfg(test)]
fn is_generated_name(deployment: &str, pod: &str) -> bool {
    generated_name(deployment, pod).is_some()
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
        AccessMode, Condition, Container, DependsOn, DeploymentRollbackStatus, DeploymentSpec,
        Endpoint, IngressRule, IngressSpec, NodeSpec, NodeStatus, PodSpec, PodStatus, PodTemplate,
        Protocol, ReplicaSyncState, ScaleToZero, ServicePort, ServiceSpec, ServiceStatus,
        VolumeClaimSpec, VolumeReplicaStatus, VolumeSpec, VolumeStatus,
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
                scale_to_zero: None,
                rollout: None,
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
            status: PodStatus {
                phase,
                ready,
                ..Default::default()
            },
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
            status: NodeStatus {
                ready,
                ..Default::default()
            },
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
            services: vec![],
            ingresses: vec![],
            leases: BTreeMap::new(),
            now_ms: 100,
            lease_ttl_ms: TTL,
            activity: BTreeMap::new(),
            analysis: BTreeMap::new(),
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
            ..Default::default()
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
            ..Default::default()
        };
        let s = state(vec![d], vec![running("web-0", "web", "n1")]);
        assert_eq!(reconcile(&s), []);
    }

    #[test]
    fn status_write_preserves_persisted_rollback_state() {
        // fleetr-ctrl#68: the observed status is an exhaustive literal;
        // without the carry-through, the first reconcile status write
        // after fleetr#279 persists rollback state would erase it.
        let rollback = DeploymentRollbackStatus {
            create_revision: 3,
            revision: 7,
            previous_revision: Some(5),
            state_revision: Some(7),
            breach_times_ms: vec![1_000, 2_000],
            decided: true,
            ..Default::default()
        };
        let mut d = deployment("web", 2);
        d.status = DeploymentStatus {
            replicas: 2,
            ready_replicas: 2,
            rollback: Some(rollback.clone()),
            ..Default::default()
        };
        // One Pod stops being ready: ready count changes, so reconcile
        // emits a status write that must keep the rollback block intact.
        let s = state(
            vec![d],
            vec![
                running("web-0", "web", "n1"),
                pod("web-1", "web", Some("n1"), PodPhase::Running, false),
            ],
        );
        let a = reconcile(&s);
        let status = a
            .iter()
            .find_map(|x| match x {
                Action::UpdateDeploymentStatus { status, .. } => Some(status),
                _ => None,
            })
            .expect("ready-count change emits a status write");
        assert_eq!(status.ready_replicas, 1);
        assert_eq!(status.rollback, Some(rollback));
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
            // Pre-status Volume: no replicas reported yet.
            status: VolumeStatus::default(),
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
    fn depends_on_volume_gates_on_reported_replica_sync() {
        let starts = |v: Volume| {
            let mut s = volume_state(Kind::Volume, "data");
            s.volumes.push(v);
            !created(&reconcile(&s)).is_empty()
        };
        let reported = |ready: bool, chain: &[&str]| {
            let mut v = volume("data", chain.len() as u64, Some(chain));
            v.status = VolumeStatus {
                ready,
                replicas: chain
                    .iter()
                    .map(|n| VolumeReplicaStatus {
                        node: n.to_string(),
                        state: if ready {
                            ReplicaSyncState::InSync
                        } else {
                            ReplicaSyncState::CatchingUp
                        },
                        generation: 0,
                        corrupt_extents: 0,
                    })
                    .collect(),
            };
            v
        };
        // Chain complete and every Node live, but replicas still catching up:
        // not Ready (the old chain/liveness-only gate started the dependent).
        assert!(!starts(reported(false, &["n1"])), "replicas not in sync");
        // Reported in sync on a live chain: Ready.
        assert!(starts(reported(true, &["n1"])));
        // status.ready does not override a dead chain Node (n2 has no lease):
        // the status may lag the snapshot.
        assert!(
            !starts(reported(true, &["n1", "n2"])),
            "ready status, dead chain node"
        );
        // No reporter active anywhere in the snapshot (empty replicas,
        // ready=false, and no other Volume has reported either): the
        // fallback still gates on chain/liveness only, so dependents are
        // not parked forever while the server supplies no replica reports
        // at all (see `volume_ready`).
        assert!(starts(volume("data", 1, Some(&["n1"]))), "no reporter");
    }

    #[test]
    fn volume_with_empty_replicas_is_not_ready_once_reporting_is_active() {
        // Another Volume in the same snapshot has reported replicas, so a
        // reporter is demonstrably active: "data" has a live chain but no
        // reported replicas yet, and its dependent stays parked. The old
        // empty-replicas fallback started the dependent here.
        let mut other = volume("other", 1, Some(&["n1"]));
        other.status = VolumeStatus {
            ready: true,
            replicas: vec![VolumeReplicaStatus {
                node: "n1".into(),
                state: ReplicaSyncState::InSync,
                generation: 0,
                corrupt_extents: 0,
            }],
        };
        let starts = |v: Volume| {
            let mut s = volume_state(Kind::Volume, "data");
            s.volumes.push(v);
            s.volumes.push(other.clone());
            !created(&reconcile(&s)).is_empty()
        };
        assert!(
            !starts(volume("data", 1, Some(&["n1"]))),
            "live chain, empty status.replicas, reporting active"
        );
        // `status.ready` without reported replicas does not count either:
        // readiness requires ready *with* reported replicas.
        let mut forged = volume("data", 1, Some(&["n1"]));
        forged.status.ready = true;
        assert!(!starts(forged), "ready=true but no reported replicas");
        // And a Volume reported ready with replicas starts its dependent
        // in the same reporting-active snapshot.
        let mut ready = volume("data", 1, Some(&["n1"]));
        ready.status = other.status.clone();
        assert!(starts(ready), "reported ready with replicas");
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

    fn service(name: &str, cluster_ip: Option<&str>, endpoints: Vec<Endpoint>) -> Service {
        Service {
            metadata: ObjectMeta {
                name: name.into(),
                ..Default::default()
            },
            spec: ServiceSpec {
                selector: labels(&[("app", name)]),
                ports: vec![ServicePort {
                    name: "http".into(),
                    port: 80,
                    target_port: 8080,
                    protocol: Protocol::Tcp,
                }],
            },
            status: ServiceStatus {
                cluster_ip: cluster_ip.map(Into::into),
                endpoints,
            },
        }
    }

    #[test]
    fn depends_on_service_needs_cluster_ip_and_a_live_ready_endpoint() {
        let endpoint = |pod: &str, ip: &str| Endpoint {
            pod: pod.into(),
            ip: ip.into(),
            node: Some("n1".into()),
        };
        let starts = |svc: Service, pods: Vec<Pod>| {
            let mut s = volume_state(Kind::Service, "db");
            s.services.push(svc);
            s.pods = pods;
            !created(&reconcile(&s)).is_empty()
        };
        let mut db = running("db-0", "db", "n1");
        db.status.pod_ip = Some("10.244.1.5".into());
        assert!(starts(
            service(
                "db",
                Some("10.96.0.1"),
                vec![endpoint("db-0", "10.244.1.5")]
            ),
            vec![db.clone()]
        ));
        assert!(
            !starts(
                service("db", None, vec![endpoint("db-0", "10.244.1.5")]),
                vec![db.clone()]
            ),
            "no cluster IP yet"
        );
        assert!(
            !starts(service("db", Some("10.96.0.1"), vec![]), vec![db.clone()]),
            "no endpoints"
        );
        assert!(
            !starts(
                service(
                    "db",
                    Some("10.96.0.1"),
                    vec![endpoint("db-0", "10.244.1.5")]
                ),
                vec![]
            ),
            "endpoint Pod deleted since the status was written"
        );
        let mut unready = db.clone();
        unready.status.ready = false;
        assert!(
            !starts(
                service(
                    "db",
                    Some("10.96.0.1"),
                    vec![endpoint("db-0", "10.244.1.5")]
                ),
                vec![unready]
            ),
            "endpoint Pod not ready"
        );
        assert!(
            !starts(
                service(
                    "db",
                    Some("10.96.0.1"),
                    vec![endpoint("db-0", "10.244.1.9")]
                ),
                vec![db]
            ),
            "endpoint IP no longer the Pod's"
        );
    }

    #[test]
    fn depends_on_ingress_needs_every_backend_service_ready_on_its_port() {
        let endpoint = Endpoint {
            pod: "db-0".into(),
            ip: "10.244.1.5".into(),
            node: Some("n1".into()),
        };
        let mut db = running("db-0", "db", "n1");
        db.status.pod_ip = Some("10.244.1.5".into());
        let ingress = |backend: &str, port: u16| Ingress {
            metadata: ObjectMeta {
                name: "shop".into(),
                ..Default::default()
            },
            spec: IngressSpec {
                rules: vec![IngressRule {
                    host: "shop.example.com".into(),
                    path: "/".into(),
                    backend_service: backend.into(),
                    backend_port: port,
                }],
            },
        };
        let starts = |ing: Ingress, svc: Option<Service>| {
            let mut s = volume_state(Kind::Ingress, "shop");
            s.ingresses.push(ing);
            s.services = svc.into_iter().collect();
            s.pods = vec![db.clone()];
            !created(&reconcile(&s)).is_empty()
        };
        let ready_svc = || service("db", Some("10.96.0.1"), vec![endpoint.clone()]);
        assert!(starts(ingress("db", 80), Some(ready_svc())));
        assert!(
            !starts(ingress("db", 8080), Some(ready_svc())),
            "backend port the Service does not declare"
        );
        assert!(
            !starts(ingress("gone", 80), Some(ready_svc())),
            "backend Service absent"
        );
        assert!(
            !starts(
                ingress("db", 80),
                Some(service("db", Some("10.96.0.1"), vec![]))
            ),
            "backend Service has no ready endpoint"
        );
        assert!(!starts(ingress("db", 80), None), "no Service at all");
    }

    #[test]
    fn depends_on_asleep_deployment_satisfies_the_gate_without_waking_it() {
        let web = || needs(deployment("web", 1), Kind::Deployment, "db");
        // Asleep with zero Pods: the dependent starts, and nothing wakes
        // db -- no db Pod is created and no status write clears its sleep.
        let s = state(vec![web(), asleep("db", 50)], vec![]);
        let a = reconcile(&s);
        assert_eq!(created(&a), ["web-0"]);
        assert!(
            !a.iter().any(|x| matches!(
                x,
                Action::UpdateDeploymentStatus { name, status }
                    if name == "db" && !status.scaled_to_zero
            )),
            "creating a dependent must not wake the dependency: {a:?}"
        );
        // Opted in but awake and not ready (waking, rolling out): gates
        // the dependent (db itself still scales up, fail-awake).
        let s = state(vec![web(), opted("db")], vec![]);
        assert!(
            !created(&reconcile(&s)).contains(&"web-0"),
            "awake, zero ready"
        );
        // A recorded sleep without the opt-in grants nothing.
        let mut forged = deployment("db", 3);
        forged.status.scaled_to_zero = true;
        forged.status.scaled_to_zero_since_ms = 50;
        let s = state(vec![web(), forged], vec![]);
        assert!(
            !created(&reconcile(&s)).contains(&"web-0"),
            "scaledToZero without spec.scaleToZero"
        );
    }

    #[test]
    fn depends_on_service_with_asleep_backend_satisfies_the_gate() {
        let starts = |svc: Service, deployments: Vec<Deployment>| {
            let mut s = volume_state(Kind::Service, "db");
            s.deployments.extend(deployments);
            s.services.push(svc);
            created(&reconcile(&s)).contains(&"web-0")
        };
        // Zero endpoints, cluster IP allocated, unambiguous asleep
        // backend: Ready for gating.
        assert!(starts(
            service("db", Some("10.96.0.1"), vec![]),
            vec![asleep("db", 50)]
        ));
        // No cluster IP yet: the exception does not invent one.
        assert!(
            !starts(service("db", None, vec![]), vec![asleep("db", 50)]),
            "no cluster IP yet"
        );
        // Backend awake with zero endpoints: broken, gates as today.
        assert!(
            !starts(service("db", Some("10.96.0.1"), vec![]), vec![opted("db")]),
            "backend awake, no endpoints"
        );
        // Ambiguous backend: a second opted-in Deployment whose template
        // also carries app=db. No exception, even though one is asleep.
        let mut other = asleep("db2", 50);
        other.spec.template.labels.insert("app".into(), "db".into());
        assert!(
            !starts(
                service("db", Some("10.96.0.1"), vec![]),
                vec![asleep("db", 50), other]
            ),
            "ambiguous backend gets no exception"
        );
    }

    #[test]
    fn depends_on_ingress_with_asleep_backend_satisfies_the_gate() {
        let ingress = Ingress {
            metadata: ObjectMeta {
                name: "shop".into(),
                ..Default::default()
            },
            spec: IngressSpec {
                rules: vec![IngressRule {
                    host: "shop.example.com".into(),
                    path: "/".into(),
                    backend_service: "db".into(),
                    backend_port: 80,
                }],
            },
        };
        let starts = |deployments: Vec<Deployment>| {
            let mut s = volume_state(Kind::Ingress, "shop");
            s.deployments.extend(deployments);
            s.ingresses.push(ingress.clone());
            s.services.push(service("db", Some("10.96.0.1"), vec![]));
            created(&reconcile(&s)).contains(&"web-0")
        };
        assert!(starts(vec![asleep("db", 50)]), "asleep backend");
        assert!(!starts(vec![opted("db")]), "awake backend, no endpoints");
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
            ..Default::default()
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
                ..Default::default()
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

    // ---- scale-to-zero (rule 8) ----

    /// Opted in: replicas 3, idle window 10s, wakeReplicas 1.
    fn opted(name: &str) -> Deployment {
        let mut d = deployment(name, 3);
        d.spec.scale_to_zero = Some(ScaleToZero {
            idle_after_seconds: 10,
            wake_replicas: 1,
        });
        d
    }

    fn asleep(name: &str, since_ms: u64) -> Deployment {
        let mut d = opted(name);
        d.status = DeploymentStatus {
            scaled_to_zero: true,
            scaled_to_zero_since_ms: since_ms,
            ..Default::default()
        };
        d
    }

    /// Move the clock to `t`, keeping n1's lease fresh.
    fn at(mut s: State, t: u64) -> State {
        s.now_ms = t;
        s.leases.insert("n1".into(), t);
        s
    }

    fn activity(s: &mut State, name: &str, last: Option<u64>, idle: Option<u64>, fresh: bool) {
        s.activity.insert(
            name.into(),
            ScaleToZeroInput {
                last_activity_ms: last,
                idle_since_ms: idle,
                fresh_reports: fresh,
            },
        );
    }

    fn status_of(a: &[Action]) -> Option<DeploymentStatus> {
        a.iter().find_map(|x| match x {
            Action::UpdateDeploymentStatus { status, .. } => Some(status.clone()),
            _ => None,
        })
    }

    #[test]
    fn idle_past_the_window_with_fresh_reports_falls_asleep_then_writes_nothing() {
        let mut d = opted("web");
        d.status = DeploymentStatus {
            replicas: 3,
            ready_replicas: 3,
            ..Default::default()
        };
        let pods = vec![
            running("web-0", "web", "n1"),
            running("web-1", "web", "n1"),
            running("web-2", "web", "n1"),
        ];
        // One millisecond short of the window: still awake, no actions.
        let mut s = at(state(vec![d.clone()], pods.clone()), 9_999);
        activity(&mut s, "web", Some(0), Some(0), true);
        assert_eq!(reconcile(&s), []);
        // Exactly one window idle: fall asleep, deleting every Pod.
        let mut s = at(state(vec![d], pods), 10_000);
        activity(&mut s, "web", Some(0), Some(0), true);
        let a = reconcile(&s);
        assert_eq!(deleted(&a), ["web-2", "web-1", "web-0"]);
        let st = status_of(&a).expect("sleep transition is written");
        assert!(st.scaled_to_zero);
        assert_eq!(st.scaled_to_zero_since_ms, 10_000);
        assert_eq!((st.awake_since_ms, st.wake_ready_since_ms), (0, 0));
        apply(&mut s, &a);
        // Counts settle to 0/0, then steady asleep emits no writes at all.
        let a = reconcile(&s);
        assert_eq!(status_updates(&a), [("web", 0, 0)]);
        apply(&mut s, &a);
        assert_eq!(reconcile(&s), []);
        s = at(s, 999_999);
        assert_eq!(reconcile(&s), [], "asleep with no new activity is steady");
    }

    #[test]
    fn missing_or_stale_activity_data_fails_awake() {
        let pods = vec![
            running("web-0", "web", "n1"),
            running("web-1", "web", "n1"),
            running("web-2", "web", "n1"),
        ];
        // No input at all: target stays replicas however old the clock is.
        let s = at(state(vec![opted("web")], pods.clone()), 999_999);
        assert_eq!(reconcile_pods(&s), []);
        // Stale reports claiming a long idle: never idle evidence.
        let mut s = at(state(vec![opted("web")], pods.clone()), 999_999);
        activity(&mut s, "web", Some(0), Some(0), false);
        assert_eq!(reconcile_pods(&s), []);
        // Fresh reports but idle-since unknown.
        let mut s = at(state(vec![opted("web")], pods), 999_999);
        activity(&mut s, "web", None, None, true);
        assert_eq!(reconcile_pods(&s), []);
        // Never slept and no Pods yet: creates the full replica count.
        let s = at(state(vec![opted("web")], vec![]), 999_999);
        assert_eq!(created(&reconcile(&s)), ["web-0", "web-1", "web-2"]);
    }

    #[test]
    fn wake_creates_wake_replicas_then_warm_up_then_full_replicas() {
        // Asleep since 5000; a connection at 6000 wakes to wakeReplicas=1,
        // not to replicas=3.
        let mut s = at(state(vec![asleep("web", 5_000)], vec![]), 6_000);
        activity(&mut s, "web", Some(6_000), Some(6_000), true);
        let a = reconcile(&s);
        assert_eq!(created(&a), ["web-0"]);
        let st = status_of(&a).expect("wake transition is written");
        assert!(!st.scaled_to_zero);
        assert_eq!(
            (
                st.scaled_to_zero_since_ms,
                st.awake_since_ms,
                st.wake_ready_since_ms
            ),
            (0, 6_000, 0)
        );
        apply(&mut s, &a);
        // Not yet ready: parked at wakeReplicas, no churn (row 4).
        s = at(s, 6_500);
        assert_eq!(reconcile_pods(&s), []);
        // First ready at 7000 anchors warm-up/cooldown.
        s.pods[0].spec.node_name = Some("n1".into());
        s.pods[0].status.phase = PodPhase::Running;
        s.pods[0].status.ready = true;
        s = at(s, 7_000);
        let a = reconcile(&s);
        assert_eq!(created(&a), [] as [&str; 0]);
        assert_eq!(status_of(&a).unwrap().wake_ready_since_ms, 7_000);
        apply(&mut s, &a);
        // Continued activity inside warm-up does not raise the target.
        activity(&mut s, "web", Some(16_000), Some(16_000), true);
        s = at(s, 16_999);
        assert_eq!(reconcile_pods(&s), []);
        // Warm-up over and activity inside the idle window: full replicas.
        s = at(s, 17_000);
        assert_eq!(created(&reconcile(&s)), ["web-1", "web-2"]);
    }

    #[test]
    fn cooldown_blocks_sleep_and_flapping_inside_it_makes_no_churn() {
        // Woke at 6000, ready at 7000, only traffic was the waking
        // connection: idle-since 6000 is a full window old at 16000, but
        // cooldown runs to 17000.
        let mut d = opted("web");
        d.status = DeploymentStatus {
            replicas: 1,
            ready_replicas: 1,
            awake_since_ms: 6_000,
            wake_ready_since_ms: 7_000,
            ..Default::default()
        };
        let mut s = at(state(vec![d], vec![running("web-0", "web", "n1")]), 16_000);
        activity(&mut s, "web", Some(6_000), Some(6_000), true);
        assert_eq!(reconcile(&s), [], "cooldown: no delete, no writes");
        // Exactly at cooldown expiry the idle window since the waking
        // connection has also elapsed: fall asleep.
        s = at(s, 17_000);
        let a = reconcile(&s);
        assert_eq!(deleted(&a), ["web-0"]);
        assert!(status_of(&a).unwrap().scaled_to_zero);
        // Bursts of activity inside cooldown change nothing either: the
        // target stays wakeReplicas, so no create/delete churn.
        let mut d = opted("web");
        d.status = DeploymentStatus {
            replicas: 1,
            ready_replicas: 1,
            awake_since_ms: 6_000,
            wake_ready_since_ms: 7_000,
            ..Default::default()
        };
        let mut s = at(state(vec![d], vec![running("web-0", "web", "n1")]), 16_000);
        for t in [16_100, 16_500, 16_999] {
            activity(&mut s, "web", Some(t), Some(t), true);
            s = at(s, t);
            assert_eq!(reconcile_pods(&s), [], "flap at {t}");
        }
    }

    #[test]
    fn asleep_is_not_woken_by_old_missing_or_baseline_data_but_force_wake_works() {
        // Activity at exactly the sleep time is pre-sleep traffic.
        let mut s = at(state(vec![asleep("web", 5_000)], vec![]), 9_000);
        activity(&mut s, "web", Some(5_000), Some(5_000), true);
        assert_eq!(reconcile(&s), []);
        // Agent restart baseline: idle-since moved, but no connection seen.
        activity(&mut s, "web", None, Some(9_000), true);
        assert_eq!(reconcile(&s), []);
        // No input at all.
        s.activity.clear();
        assert_eq!(reconcile(&s), []);
        // Force-wake label newer than the sleep wakes it.
        s.deployments[0]
            .metadata
            .labels
            .insert("force-wake-ms".into(), "6000".into());
        assert_eq!(created(&reconcile(&s)), ["web-0"]);
        // Stale, non-numeric, and negative label values are ignored.
        for v in ["5000", "soon", "-5", "99999999999999999999999"] {
            s.deployments[0]
                .metadata
                .labels
                .insert("force-wake-ms".into(), v.into());
            assert_eq!(reconcile(&s), [], "label {v:?} must not wake");
        }
    }

    #[test]
    fn scale_down_is_ungated_and_wake_is_gated_by_depends_on() {
        // Awake and idle, dependency missing: Pods still deleted.
        let web = needs(opted("web"), Kind::Deployment, "db");
        let mut s = at(
            state(vec![web], vec![running("web-0", "web", "n1")]),
            10_000,
        );
        activity(&mut s, "web", Some(0), Some(0), true);
        assert_eq!(deleted(&reconcile(&s)), ["web-0"]);
        // Asleep, activity arrives, dependency still missing: the wake is
        // recorded but no Pod is created until the dependency is Ready.
        let web = needs(asleep("web", 5_000), Kind::Deployment, "db");
        let mut s = at(state(vec![web], vec![]), 6_000);
        activity(&mut s, "web", Some(6_000), Some(6_000), true);
        let a = reconcile(&s);
        assert_eq!(created(&a), [] as [&str; 0]);
        assert_eq!(status_of(&a).unwrap().awake_since_ms, 6_000);
        apply(&mut s, &a);
        s.deployments.push(deployment("db", 0));
        assert_eq!(created(&reconcile(&s)), ["web-0"]);
    }

    #[test]
    fn disabling_scale_to_zero_resets_status_and_restores_replicas() {
        let mut d = asleep("web", 5_000);
        d.spec.scale_to_zero = None;
        d.spec.replicas = 2;
        let s = at(state(vec![d], vec![]), 6_000);
        let a = reconcile(&s);
        assert_eq!(created(&a), ["web-0", "web-1"]);
        let st = status_of(&a).unwrap();
        assert_eq!(
            (
                st.scaled_to_zero,
                st.scaled_to_zero_since_ms,
                st.awake_since_ms,
                st.wake_ready_since_ms
            ),
            (false, 0, 0, 0)
        );
    }

    #[test]
    fn random_activity_timelines_never_churn_or_exceed_replicas() {
        // Seeded simulation: random connections and report freshness over
        // a timeline; created Pods become Ready on the next step.
        for seed in 1..=50u64 {
            let mut r = Rng(seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1);
            let mut s = at(state(vec![opted("web")], vec![]), 0);
            let mut last_conn: Option<u64> = None;
            let mut observed_since = 0u64;
            for step in 0..200u64 {
                let t = step * 1_000;
                if r.chance(4) {
                    last_conn = Some(t);
                }
                if r.chance(20) {
                    observed_since = t; // agent restart resets the baseline
                }
                let fresh = !r.chance(5);
                let idle = Some(last_conn.unwrap_or(0).max(observed_since));
                activity(&mut s, "web", last_conn, idle, fresh);
                s = at(s, t);
                let a = reconcile(&s);
                assert!(
                    created(&a).is_empty() || deleted(&a).is_empty(),
                    "seed {seed} step {step}: create+delete churn {a:?}"
                );
                if s.deployments[0].status.scaled_to_zero
                    && !last_conn
                        .is_some_and(|c| c > s.deployments[0].status.scaled_to_zero_since_ms)
                {
                    assert!(
                        created(&a).is_empty(),
                        "seed {seed} step {step}: asleep without new activity created Pods"
                    );
                }
                apply(&mut s, &a);
                assert!(
                    s.pods.len() <= 3,
                    "seed {seed} step {step}: {} Pods exceed replicas",
                    s.pods.len()
                );
                for p in &mut s.pods {
                    p.spec.node_name = Some("n1".into());
                    p.status.phase = PodPhase::Running;
                    p.status.ready = true;
                }
            }
        }
    }

    #[test]
    fn sleep_wake_sleep_converges() {
        // 3 awake -> idle -> 0 -> connection -> 1 -> idle -> 0, applying
        // every action and marking Pods Ready between passes.
        let mut s = at(state(vec![opted("web")], vec![]), 0);
        activity(&mut s, "web", Some(0), Some(0), true);
        let settle = |s: &mut State| {
            for _ in 0..10 {
                let a = reconcile(s);
                if a.is_empty() {
                    return;
                }
                apply(s, &a);
                for p in &mut s.pods {
                    p.spec.node_name = Some("n1".into());
                    p.status.phase = PodPhase::Running;
                    p.status.ready = true;
                }
            }
            panic!("no fixpoint: {:?}", reconcile(s));
        };
        settle(&mut s);
        assert_eq!(s.pods.len(), 3);
        s = at(s, 10_000);
        settle(&mut s);
        assert_eq!(s.pods.len(), 0);
        assert!(s.deployments[0].status.scaled_to_zero);
        activity(&mut s, "web", Some(20_000), Some(20_000), true);
        s = at(s, 20_000);
        settle(&mut s);
        assert_eq!(s.pods.len(), 1, "wake target, warm-up holds");
        s = at(s, 40_000);
        settle(&mut s);
        assert_eq!(s.pods.len(), 0);
        assert!(s.deployments[0].status.scaled_to_zero);
    }

    // ---- ownership and garbage collection (rule 6) ----

    fn owner_ref(name: &str, incarnation: u64) -> OwnerRef {
        OwnerRef {
            kind: Kind::Deployment,
            name: name.into(),
            incarnation,
        }
    }

    fn owned_by(mut p: Pod, name: &str, incarnation: u64) -> Pod {
        p.metadata.owner = Some(owner_ref(name, incarnation));
        p
    }

    #[test]
    fn created_pods_record_their_owner_and_incarnation() {
        let mut d = deployment("web", 2);
        d.metadata.resource_version = 42;
        let a = reconcile_pods(&state(vec![d], vec![]));
        let pods: Vec<&Pod> = a
            .iter()
            .filter_map(|a| match a {
                Action::CreatePod(p) => Some(p),
                _ => None,
            })
            .collect();
        assert_eq!(pods.len(), 2);
        for p in pods {
            assert_eq!(p.metadata.owner, Some(owner_ref("web", 42)));
        }
    }

    #[test]
    fn pod_of_a_deleted_deployment_is_collected_even_if_running_and_ready() {
        let orphan = owned_by(running("old-0", "old", "n1"), "old", 5);
        let mut pending = pod("old-1", "old", None, PodPhase::Pending, false);
        pending.metadata.owner = Some(owner_ref("old", 5));
        let done = owned_by(
            pod("old-2", "old", Some("ghost"), PodPhase::Succeeded, false),
            "old",
            5,
        );
        let s = state(
            vec![deployment("web", 1)],
            vec![orphan, pending, done, running("web-0", "web", "n1")],
        );
        let a = reconcile_pods(&s);
        assert_eq!(deleted(&a), ["old-0", "old-1", "old-2"]);
        assert_eq!(created(&a), Vec::<&str>::new());
    }

    #[test]
    fn recreated_deployment_does_not_adopt_the_previous_incarnations_pods() {
        // `web` was recreated at revision 20 (and updated since, now at 25). Its old
        // Pods, created when it was at revision 7, match its selector and name.
        let mut d = deployment("web", 2);
        d.metadata.create_revision = 20;
        d.metadata.resource_version = 25;
        let old0 = owned_by(running("web-0", "web", "n1"), "web", 7);
        let old1 = owned_by(running("web-1", "web", "n1"), "web", 7);
        let mut s = state(vec![d], vec![old0, old1]);

        let a = reconcile_pods(&s);
        assert_eq!(deleted(&a), ["web-0", "web-1"]);
        // The old Pods do not count: two fresh Pods are created (their names avoid the
        // old Pods' names, which are only being deleted).
        assert_eq!(created(&a), ["web-2", "web-3"]);
        let status = reconcile(&s)
            .into_iter()
            .find(|x| matches!(x, Action::UpdateDeploymentStatus { .. }));
        assert_eq!(status, None, "stale Pods are not counted: 0 == 0 observed");

        apply(&mut s, &a);
        assert_eq!(s.pods.len(), 2);
        assert!(s
            .pods
            .iter()
            .all(|p| p.metadata.owner == Some(owner_ref("web", 25))));
        // Same revision, no more garbage: the new Pods are current (25 >= 20).
        assert_eq!(deleted(&reconcile_pods(&s)), Vec::<&str>::new());
    }

    #[test]
    fn stale_pods_never_satisfy_depends_on() {
        let mut db = deployment("db", 1);
        db.metadata.create_revision = 20;
        db.metadata.resource_version = 30;
        let web = needs(deployment("web", 1), Kind::Deployment, "db");
        let s = state(
            vec![db, web],
            vec![owned_by(running("db-0", "db", "n1"), "db", 3)],
        );
        let a = reconcile_pods(&s);
        // db is not ready (its only Pod is a previous incarnation's), so web waits.
        assert_eq!(created(&a), ["db-1"]);
        assert_eq!(deleted(&a), ["db-0"]);
    }

    #[test]
    fn deployment_updates_do_not_make_its_pods_stale() {
        // Created at revision 20, bumped to 90 by status/spec writes: Pods stamped
        // with 20 stay current, so a controller's own status writes never trigger GC.
        let mut d = deployment("web", 1);
        d.metadata.create_revision = 20;
        d.metadata.resource_version = 90;
        let s = state(
            vec![d],
            vec![owned_by(running("web-0", "web", "n1"), "web", 20)],
        );
        assert_eq!(reconcile_pods(&s), []);
    }

    #[test]
    fn unknown_create_revision_never_collects_pods() {
        // `create_revision == 0` means the Deployment was not read from the
        // store, so its incarnation is unknown: even a Pod stamped with an
        // incarnation older than the Deployment's latest `resource_version`
        // is kept and counts, never judged stale.
        let mut d = deployment("web", 1);
        assert_eq!(d.metadata.create_revision, 0);
        d.metadata.resource_version = 25;
        let s = state(
            vec![d],
            vec![owned_by(running("web-0", "web", "n1"), "web", 7)],
        );
        assert_eq!(reconcile_pods(&s), []);
    }

    #[test]
    fn recorded_owner_beats_selector_and_a_legacy_pod_is_still_adopted() {
        // `a-wide` selects everything, but the Pod records `b`: it is b's.
        let mut wide = deployment("a-wide", 1);
        wide.spec.selector = labels(&[("tier", "web")]);
        let mut b = deployment("b", 1);
        b.spec.template.labels.insert("tier".into(), "web".into());
        let mut p = owned_by(running("b-0", "b", "n1"), "b", 0);
        p.metadata.labels.insert("tier".into(), "web".into());
        let legacy = running("a-wide-0", "a-wide", "n1");
        let mut legacy = legacy;
        legacy.metadata.labels.insert("tier".into(), "web".into());
        let s = state(vec![wide, b], vec![p, legacy]);
        assert_eq!(s.owner(&s.pods[0]).unwrap().metadata.name, "b");
        // No owner reference: still adopted by selector/name, and never collected.
        assert_eq!(s.owner(&s.pods[1]).unwrap().metadata.name, "a-wide");
        assert!(deleted(&reconcile_pods(&s))
            .iter()
            .all(|n| *n != "a-wide-0"));
    }

    #[test]
    fn pod_owned_by_another_kind_is_neither_collected_nor_adopted() {
        for deployment_exists in [true, false] {
            let mut p = running("web-0", "web", "n1");
            p.metadata.owner = Some(OwnerRef {
                kind: Kind::Node,
                name: "web".into(),
                incarnation: 0,
            });
            let ds = if deployment_exists {
                vec![deployment("web", 1)]
            } else {
                vec![]
            };
            let s = state(ds, vec![p]);
            let a = reconcile_pods(&s);
            assert!(deleted(&a).is_empty(), "exists={deployment_exists}: {a:?}");
            // Not web's Pod although its labels and name match: it is not counted, so
            // web gets its own Pod.
            assert!(s.owner(&s.pods[0]).is_none());
            assert_eq!(created(&a).len(), usize::from(deployment_exists));
        }
    }

    #[test]
    fn legacy_pod_of_a_missing_deployment_is_not_collected() {
        let s = state(vec![], vec![running("x-0", "x", "n1")]);
        assert_eq!(reconcile_pods(&s), []);
    }

    /// A Deployment with a long name, selecting `tier=web` like its
    /// overlapping peers, so only the generated Pod name can tell them apart.
    fn long_named(name: &str) -> Deployment {
        let mut d = deployment(name, 1);
        d.spec.selector = labels(&[("tier", "web")]);
        d.spec.template.labels = labels(&[("tier", "web")]);
        d
    }

    fn legacy_tier_pod(name: &str) -> Pod {
        let mut p = running(name, "unused", "n1");
        p.metadata.labels = labels(&[("tier", "web")]);
        p
    }

    #[test]
    fn ambiguous_truncated_legacy_pod_is_owned_by_neither_deployment() {
        // Both names share the first 61 chars, so next_pod_name truncates
        // both to the same 61-char prefix and the legacy Pod `<prefix>-0`
        // matches both equally. Neither may adopt, count, or delete it:
        // each creates its own Pod instead.
        let prefix = "a".repeat(61);
        let mut alpha = long_named(&format!("{prefix}-alpha"));
        let mut beta = long_named(&format!("{prefix}-beta"));
        // Recorded as owning one Pod each, so the status write shows the
        // observed count dropping to zero for both.
        for d in [&mut alpha, &mut beta] {
            d.status.replicas = 1;
            d.status.ready_replicas = 1;
        }
        let legacy = legacy_tier_pod(&format!("{prefix}-0"));
        let s = state(vec![alpha, beta], vec![legacy]);
        assert!(s.owner(&s.pods[0]).is_none());
        let a = reconcile(&s);
        assert!(deleted(&a).is_empty(), "{a:?}");
        assert_eq!(created(&a).len(), 2, "{a:?}");
        // Not counted by either Deployment either.
        let counted: Vec<u64> = a
            .iter()
            .filter_map(|act| match act {
                Action::UpdateDeploymentStatus { status, .. } => Some(status.replicas),
                _ => None,
            })
            .collect();
        assert_eq!(counted, [0, 0], "{a:?}");
    }

    #[test]
    fn exact_generated_name_beats_a_truncated_match_for_a_legacy_pod() {
        // The Pod carries the exact Deployment's whole 61-char name, while
        // the longer Deployment only matches by its truncated prefix.
        let prefix = "a".repeat(61);
        let exact = long_named(&prefix);
        let truncated = long_named(&format!("{prefix}-beta"));
        let legacy = legacy_tier_pod(&format!("{prefix}-0"));
        // Truncated candidate first: list order must not decide.
        let s = state(vec![truncated, exact], vec![legacy]);
        assert_eq!(s.owner(&s.pods[0]).unwrap().metadata.name, prefix);
        let a = reconcile_pods(&s);
        assert!(deleted(&a).is_empty(), "{a:?}");
        // The exact Deployment counts the Pod; only the other creates one.
        assert_eq!(created(&a).len(), 1, "{a:?}");
    }

    #[test]
    fn single_truncated_match_still_adopts_a_legacy_pod() {
        let prefix = "a".repeat(61);
        let only = long_named(&format!("{prefix}-alpha"));
        let legacy = legacy_tier_pod(&format!("{prefix}-0"));
        let s = state(vec![only], vec![legacy]);
        assert_eq!(
            s.owner(&s.pods[0]).unwrap().metadata.name,
            format!("{prefix}-alpha")
        );
        assert_eq!(reconcile_pods(&s), []);
    }

    #[test]
    fn garbage_deletes_come_after_node_marks_and_before_deployments_by_name() {
        let mut s = state(
            vec![deployment("web", 1)],
            vec![
                owned_by(running("z-0", "z", "n1"), "z", 1),
                owned_by(running("a-0", "a", "n1"), "a", 1),
                pod("web-9", "web", None, PodPhase::Failed, false),
            ],
        );
        s.nodes.push(node("n2", true)); // no lease: marked NotReady
        let a = reconcile_pods(&s);
        assert!(matches!(&a[0], Action::MarkNodeNotReady { node } if node == "n2"));
        assert_eq!(deleted(&a), ["a-0", "z-0", "web-9"]);
    }

    // ---- randomized convergence ----

    // --- Rule 9: metrics-driven rollback execution (fleetr-ctrl#41) ---

    /// `web` mid-rollout to image `oci:v2`: one Ready outdated Pod (the
    /// previous template, image `oci:test`) and no current Pod yet, so an
    /// unparked pass creates exactly one surge Pod.
    fn rolling_state() -> State {
        let mut d = deployment("web", 1);
        d.spec.template.spec.containers[0].image = "oci:v2".into();
        state(vec![d], vec![running("web-0", "web", "n1")])
    }

    fn analysis_input(
        revision: u64,
        verdict: AnalysisVerdict,
        state: RollbackState,
    ) -> RolloutAnalysisInput {
        RolloutAnalysisInput {
            revision,
            previous_revision: Some(revision - 1),
            previous_template: Some(deployment("web", 1).spec.template),
            verdict,
            config: RollbackConfig {
                required_breaches: 3,
                breach_window_ms: 60_000,
            },
            state,
        }
    }

    /// One analysed tick at `now_ms`: feeds `verdict`, persists the
    /// returned state into `persisted`, returns the Pod/rollback actions
    /// (status writes filtered out).
    fn analysed_tick(
        base: &State,
        revision: u64,
        verdict: AnalysisVerdict,
        now_ms: u64,
        persisted: &mut RollbackState,
    ) -> Vec<Action> {
        let mut s = base.clone();
        s.now_ms = now_ms;
        // Keep the lease fresh at the tick time.
        s.leases.insert("n1".into(), now_ms);
        s.analysis.insert(
            "web".into(),
            analysis_input(revision, verdict, persisted.clone()),
        );
        let (actions, next) = reconcile_with_analysis(&s);
        *persisted = next["web"].clone();
        actions
            .into_iter()
            .filter(|a| !matches!(a, Action::UpdateDeploymentStatus { .. }))
            .collect()
    }

    fn rollbacks(a: &[Action]) -> Vec<&Action> {
        a.iter()
            .filter(|x| matches!(x, Action::RollbackDeployment { .. }))
            .collect()
    }

    #[test]
    fn sustained_breach_emits_exactly_one_rollback_and_parks_the_rollout() {
        use AnalysisVerdict::{Breach, Healthy};
        let base = rolling_state();
        let mut persisted = RollbackState::default();
        // Breaches below the required count: rollout still advances.
        let a = analysed_tick(&base, 2, Breach, 1_000, &mut persisted);
        assert!(rollbacks(&a).is_empty());
        assert_eq!(created(&a).len(), 1, "first breach must not park: {a:?}");
        let a = analysed_tick(&base, 2, Breach, 2_000, &mut persisted);
        assert!(rollbacks(&a).is_empty());
        // Third sustained breach: exactly one rollback action naming the
        // previous revision/template, and no rollout progress this tick.
        let a = analysed_tick(&base, 2, Breach, 3_000, &mut persisted);
        assert_eq!(
            a,
            [Action::RollbackDeployment {
                name: "web".into(),
                from_revision: 2,
                to_revision: Some(1),
                template: deployment("web", 1).spec.template,
            }]
        );
        // Stickiness end to end: later ticks, healthy or breaching, emit
        // no second rollback and never resume revision 2 (no creates, no
        // deletes of the outdated Pod).
        for (verdict, now_ms) in [(Healthy, 4_000), (Breach, 5_000), (Healthy, 6_000)] {
            let a = analysed_tick(&base, 2, verdict, now_ms, &mut persisted);
            assert!(a.is_empty(), "parked after rollback, got {a:?}");
        }
        // A new revision resets analysis: the rollout may advance again
        // and needs its own sustained breach to roll back.
        let a = analysed_tick(&base, 3, Healthy, 7_000, &mut persisted);
        assert_eq!(created(&a).len(), 1, "new revision unparks: {a:?}");
        assert!(!persisted.rollback_decided);
        assert!(!persisted.rollback_action_emitted);
    }

    #[test]
    fn single_breach_never_rolls_back_or_parks() {
        use AnalysisVerdict::{Breach, Healthy};
        let base = rolling_state();
        let mut persisted = RollbackState::default();
        for (verdict, now_ms) in [(Breach, 1_000), (Healthy, 2_000), (Breach, 3_000)] {
            let a = analysed_tick(&base, 2, verdict, now_ms, &mut persisted);
            assert!(rollbacks(&a).is_empty(), "{a:?}");
            assert_eq!(created(&a).len(), 1, "rollout advances: {a:?}");
        }
    }

    #[test]
    fn insufficient_data_pauses_without_rollback_or_progress() {
        use AnalysisVerdict::{Breach, InsufficientData};
        let base = rolling_state();
        let mut persisted = RollbackState::default();
        // Pause: no rollback action, and no create/delete claiming the
        // rollout progressed on no data.
        for now_ms in [1_000, 2_000] {
            let a = analysed_tick(&base, 2, InsufficientData, now_ms, &mut persisted);
            assert!(a.is_empty(), "paused tick must park, got {a:?}");
        }
        // Pauses neither advance nor clear the breach count: two breaches
        // around a pause still do not roll back, the third does.
        let a = analysed_tick(&base, 2, Breach, 3_000, &mut persisted);
        assert!(rollbacks(&a).is_empty());
        let a = analysed_tick(&base, 2, InsufficientData, 4_000, &mut persisted);
        assert!(a.is_empty(), "{a:?}");
        let a = analysed_tick(&base, 2, Breach, 5_000, &mut persisted);
        assert!(rollbacks(&a).is_empty(), "only two breaches so far: {a:?}");
        let a = analysed_tick(&base, 2, Breach, 6_000, &mut persisted);
        assert_eq!(rollbacks(&a).len(), 1, "{a:?}");
    }

    #[test]
    fn steady_state_never_rolls_back_regardless_of_verdicts() {
        use AnalysisVerdict::Breach;
        // No outdated Pods: not a rollout, so breaches accumulate nothing
        // and no rollback is emitted however often they repeat.
        let base = state(
            vec![deployment("web", 1)],
            vec![running("web-0", "web", "n1")],
        );
        let mut persisted = RollbackState::default();
        for now_ms in [1_000, 2_000, 3_000, 4_000] {
            let a = analysed_tick(&base, 2, Breach, now_ms, &mut persisted);
            assert!(a.is_empty(), "steady state is a no-op, got {a:?}");
        }
        assert!(persisted.breach_times_ms.is_empty());
        assert!(!persisted.rollback_decided);
    }

    #[test]
    fn decided_rollback_without_previous_template_parks_until_one_is_supplied() {
        use AnalysisVerdict::Breach;
        let base = rolling_state();
        let mut persisted = RollbackState::default();
        // Caller cannot name the target yet: the decision still parks the
        // rollout but emits nothing and does not consume the emission.
        for now_ms in [1_000, 2_000, 3_000, 4_000] {
            let mut s = base.clone();
            s.now_ms = now_ms;
            s.leases.insert("n1".into(), now_ms);
            let mut input = analysis_input(2, Breach, persisted.clone());
            input.previous_template = None;
            input.previous_revision = None;
            s.analysis.insert("web".into(), input);
            let (actions, next) = reconcile_with_analysis(&s);
            persisted = next["web"].clone();
            let a: Vec<_> = actions
                .into_iter()
                .filter(|x| !matches!(x, Action::UpdateDeploymentStatus { .. }))
                .collect();
            if now_ms >= 3_000 {
                assert!(a.is_empty(), "decided but targetless: park, got {a:?}");
            }
        }
        assert!(persisted.rollback_decided);
        assert!(!persisted.rollback_action_emitted);
        // Once the template is supplied, the one rollback action fires.
        let a = analysed_tick(&base, 2, Breach, 5_000, &mut persisted);
        assert_eq!(rollbacks(&a).len(), 1, "{a:?}");
        let a = analysed_tick(&base, 2, Breach, 6_000, &mut persisted);
        assert!(a.is_empty(), "{a:?}");
    }

    #[test]
    fn analysis_state_for_absent_deployment_is_preserved() {
        let mut s = state(vec![], vec![]);
        let kept = RollbackState {
            revision: Some(2),
            breach_times_ms: vec![1_000],
            rollback_decided: false,
            rollback_action_emitted: false,
        };
        s.analysis.insert(
            "web".into(),
            analysis_input(2, AnalysisVerdict::Breach, kept.clone()),
        );
        let (_, next) = reconcile_with_analysis(&s);
        assert_eq!(next["web"], kept);
    }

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
                Action::UpdateDeploymentStatus { name, status } => {
                    let d = s.deployments.iter_mut().find(|d| &d.metadata.name == name);
                    let d = d.expect("updated deployment exists");
                    d.status = status.clone();
                }
                Action::RollbackDeployment { name, template, .. } => {
                    let d = s.deployments.iter_mut().find(|d| &d.metadata.name == name);
                    let d = d.expect("rolled-back deployment exists");
                    d.spec.template = template.clone();
                }
            }
        }
    }

    fn status_updates(a: &[Action]) -> Vec<(&str, u64, u64)> {
        a.iter()
            .filter_map(|a| match a {
                Action::UpdateDeploymentStatus { name, status } => {
                    Some((name.as_str(), status.replicas, status.ready_replicas))
                }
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
                // Some Pods record their owner, as created Pods do; the rest stay legacy.
                if r.chance(2) {
                    p.metadata.owner = Some(owner_ref(name, 60));
                }
                s.pods.push(p);
            }
            // Garbage: a Pod of a Deployment that does not exist, and (when this
            // Deployment was recreated at revision 50) a Pod of its previous incarnation.
            if r.chance(3) {
                let mut p = pod(&format!("{name}-90"), name, None, PodPhase::Running, true);
                p.metadata.owner = Some(owner_ref(&format!("gone{i}"), 1));
                s.pods.push(p);
            }
            if r.chance(3) {
                // A Deployment's revision is never older than its creation.
                let d = s.deployments.last_mut().unwrap();
                d.metadata.create_revision = 50;
                d.metadata.resource_version = 60;
                let mut p = pod(&format!("{name}-91"), name, None, PodPhase::Pending, false);
                p.metadata.owner = Some(owner_ref(name, 10));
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
            // No Pod outlives its recorded owner or a newer incarnation of it.
            for p in &s.pods {
                if p.metadata.owner.is_some() {
                    assert!(
                        s.owner(p).is_some(),
                        "seed {seed}: {} outlived its owner",
                        p.metadata.name
                    );
                }
            }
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
            Kind::Pod
            | Kind::Lease
            | Kind::Service
            | Kind::Ingress
            | Kind::Volume
            | Kind::VolumeClaim
            | Kind::Role
            | Kind::Binding => {
                unreachable!("not generated")
            }
        })
    }
}
