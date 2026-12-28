//! Metrics-driven automatic rollback: the sans-IO decision core
//! (fleetr-ctrl#36).
//!
//! [`decide_rollback`] is a pure function of one analysis verdict, the
//! rollout revision it belongs to, an explicit [`RollbackState`] the
//! caller persists, and `now_ms`. It decides whether a Deployment rollout
//! in progress may `Continue`, must `Pause` analysis for lack of data, or
//! must `Rollback` because a threshold breach is sustained. Executing the
//! decision is `reconcile`'s job (fleetr-ctrl#41: exactly one
//! `Action::RollbackDeployment` per rollout revision); the
//! `rollout.analysis` schema/KCL surface and wiring verdict production
//! into the server loop are follow-up work.
//!
//! fleetr-ctrl does not depend on fleetr-metrics, so the verdict input is
//! the minimal local [`AnalysisVerdict`] rather than that crate's
//! `Verdict`. The mapping the caller applies is one-to-one and drops the
//! measured value and sample count, which this decision does not need:
//! `Verdict::Healthy { .. }` -> [`AnalysisVerdict::Healthy`],
//! `Verdict::Breach { .. }` -> [`AnalysisVerdict::Breach`], and
//! `Verdict::InsufficientData { .. }` ->
//! [`AnalysisVerdict::InsufficientData`]. Adding a fleetr-metrics
//! dependency to remove that mapping is a design decision for a follow-up,
//! not something this slice smuggles in.
//!
//! Rules:
//! 1. A single breaching verdict never rolls back: rollback needs
//!    `required_breaches` breaches inside `breach_window_ms`, and the
//!    required count is clamped to at least 2 so no configuration can
//!    reintroduce single-verdict rollback. A `Healthy` verdict clears the
//!    accumulated breaches, so the breaches must be sustained, not merely
//!    frequent over the whole rollout.
//! 2. `InsufficientData` pauses analysis: it neither counts as a breach
//!    nor as success, so it neither advances nor clears the accumulated
//!    breaches. Breaches older than the window still expire by time, so a
//!    long data outage cannot combine stale breaches with fresh ones.
//! 3. Once `Rollback` is decided for a rollout revision it is sticky:
//!    later verdicts for that revision, healthy or not, keep returning
//!    `Rollback`.
//! 4. A new rollout revision resets the state, including a sticky
//!    rollback decision made for the previous revision.
//! 5. Analysis only applies while a rollout is in progress. In steady
//!    state the decision is `Continue` and verdicts accumulate nothing;
//!    the state is preserved, so if the same revision's rollout resumes
//!    (or a decided rollback has not been acted on yet) nothing is lost.
//!
//! The defaults in [`RollbackConfig`] are a hypothesis: the breach count
//! and window are unverified. Verification is an end-to-end run with fake
//! metrics and synthetic traffic (docs/PLAN.md in fleetr), measuring
//! detection delay and the false-rollback rate, which is a follow-up, not
//! this slice.

/// One rollout-analysis verdict, mapped from fleetr-metrics' `Verdict`
/// (see the module docs). Keeping insufficient-data distinct from healthy
/// is the point: no data must never roll back, and must never declare a
/// rollout good either.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AnalysisVerdict {
    /// The measured value is within the analysis threshold.
    Healthy,
    /// The measured value breaches the analysis threshold.
    Breach,
    /// Too few samples (or no usable measurement) to judge.
    InsufficientData,
}

/// What the controller should do with the rollout this tick.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RollbackDecision {
    /// Let the rollout proceed. Also the steady-state no-op.
    Continue,
    /// Insufficient data: hold analysis (and the rollout decision) until
    /// a verdict with enough samples arrives. Neither progress nor
    /// rollback is justified on no data.
    Pause,
    /// Sustained breach: roll this revision back. Sticky per revision.
    Rollback,
}

/// Sustained-breach parameters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RollbackConfig {
    /// Breaches inside `breach_window_ms`, with no `Healthy` verdict in
    /// between, required to roll back. Values below 2 are clamped to 2:
    /// a single breaching verdict never rolls back (rule 1).
    pub required_breaches: u32,
    /// Sliding window the breaches must fall inside. A breach exactly
    /// `breach_window_ms` old still counts; older breaches expire.
    pub breach_window_ms: u64,
}

impl Default for RollbackConfig {
    /// Hypothesis defaults (see the module docs): 3 breaches within
    /// 5 minutes, uninterrupted by a healthy verdict, roll back.
    fn default() -> Self {
        Self {
            required_breaches: 3,
            breach_window_ms: 300_000,
        }
    }
}

/// Decision state the caller persists between ticks (and across restarts):
/// plain data, no handles. `revision` is the rollout revision the rest of
/// the state belongs to; a different revision resets it (rule 4).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RollbackState {
    /// Rollout revision this state belongs to; `None` before the first
    /// tick.
    pub revision: Option<u64>,
    /// Timestamps (`now_ms` of the tick) of the breaches accumulated for
    /// `revision` since the last `Healthy` verdict, oldest first.
    /// Expired entries are pruned on every tick.
    pub breach_times_ms: Vec<u64>,
    /// Latched once rollback is decided for `revision` (rule 3).
    pub rollback_decided: bool,
    /// Latched by `reconcile` once it has emitted the rollback action for
    /// `revision`, so the sticky decision (rule 3) produces exactly one
    /// action per rollout revision. `decide_rollback` never sets it; a
    /// new revision resets it with the rest of the state (rule 4).
    pub rollback_action_emitted: bool,
}

/// Everything one analysis tick observes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RollbackInput {
    /// Rollout revision under analysis. A change resets the state.
    pub revision: u64,
    /// Whether a rollout of `revision` is actually in progress. In steady
    /// state (`false`) analysis does not apply (rule 5).
    pub rollout_in_progress: bool,
    /// The latest analysis verdict for this rollout.
    pub verdict: AnalysisVerdict,
    /// The caller's clock, in milliseconds. The core never reads a clock
    /// itself. A clock moving backwards expires nothing.
    pub now_ms: u64,
}

/// Decide one analysis tick: verdict + `now_ms` + config in, decision +
/// next state out. Pure; the caller persists the returned state and acts
/// on the decision.
pub fn decide_rollback(
    config: &RollbackConfig,
    state: &RollbackState,
    input: &RollbackInput,
) -> (RollbackDecision, RollbackState) {
    // Rule 4: a new revision starts fresh, sticky decision included.
    let mut next = if state.revision == Some(input.revision) {
        state.clone()
    } else {
        RollbackState {
            revision: Some(input.revision),
            ..RollbackState::default()
        }
    };

    // Rule 5: steady state is a no-op. The state is preserved (not
    // accumulated into, not cleared), so a resumed rollout of the same
    // revision picks up exactly where it left off.
    if !input.rollout_in_progress {
        return (RollbackDecision::Continue, next);
    }

    // Rule 3: a decided rollback is sticky for this revision.
    if next.rollback_decided {
        return (RollbackDecision::Rollback, next);
    }

    // Breaches older than the window expire by time on every tick,
    // whatever the verdict: stale breaches must not combine with fresh
    // ones into a "sustained" breach (rule 2's expiry half). A breach
    // timestamped in the future (clock moved backwards) is kept.
    next.breach_times_ms
        .retain(|&t| t > input.now_ms || input.now_ms - t <= config.breach_window_ms);

    match input.verdict {
        AnalysisVerdict::Healthy => {
            // Success clears the accumulation: breaches must be
            // sustained, with no healthy verdict in between.
            next.breach_times_ms.clear();
            (RollbackDecision::Continue, next)
        }
        AnalysisVerdict::InsufficientData => {
            // Rule 2: pause. The accumulation is left exactly as the
            // time-based expiry above left it.
            (RollbackDecision::Pause, next)
        }
        AnalysisVerdict::Breach => {
            next.breach_times_ms.push(input.now_ms);
            // Rule 1: never roll back on a single verdict, whatever the
            // configuration says.
            let required = config.required_breaches.max(2) as usize;
            if next.breach_times_ms.len() >= required {
                next.rollback_decided = true;
                (RollbackDecision::Rollback, next)
            } else {
                (RollbackDecision::Continue, next)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn config() -> RollbackConfig {
        RollbackConfig {
            required_breaches: 3,
            breach_window_ms: 60_000,
        }
    }

    fn tick(
        state: &RollbackState,
        revision: u64,
        verdict: AnalysisVerdict,
        now_ms: u64,
    ) -> (RollbackDecision, RollbackState) {
        decide_rollback(
            &config(),
            state,
            &RollbackInput {
                revision,
                rollout_in_progress: true,
                verdict,
                now_ms,
            },
        )
    }

    use AnalysisVerdict::{Breach, Healthy, InsufficientData};
    use RollbackDecision::{Continue, Pause, Rollback};

    /// Drive a sequence of (verdict, now_ms) ticks at one revision and
    /// collect the decisions.
    fn run(revision: u64, ticks: &[(AnalysisVerdict, u64)]) -> Vec<RollbackDecision> {
        let mut state = RollbackState::default();
        ticks
            .iter()
            .map(|&(verdict, now_ms)| {
                let (decision, next) = tick(&state, revision, verdict, now_ms);
                state = next;
                decision
            })
            .collect()
    }

    #[test]
    fn single_breach_never_rolls_back() {
        // Rule 1: one breach, then nothing but healthy verdicts.
        assert_eq!(
            run(1, &[(Breach, 0), (Healthy, 1_000), (Healthy, 2_000)]),
            [Continue, Continue, Continue]
        );
        // Two breaches are still below the required three.
        assert_eq!(
            run(1, &[(Breach, 0), (Breach, 1_000)]),
            [Continue, Continue]
        );
    }

    #[test]
    fn sustained_breach_rolls_back_at_the_required_count() {
        assert_eq!(
            run(1, &[(Breach, 0), (Breach, 10_000), (Breach, 20_000)]),
            [Continue, Continue, Rollback]
        );
    }

    #[test]
    fn required_breaches_below_two_is_clamped() {
        // Rule 1 holds even if the caller configures 1 (or 0): the first
        // breach continues, the second rolls back.
        for required_breaches in [0, 1] {
            let config = RollbackConfig {
                required_breaches,
                breach_window_ms: 60_000,
            };
            let input = |now_ms| RollbackInput {
                revision: 1,
                rollout_in_progress: true,
                verdict: Breach,
                now_ms,
            };
            let (first, state) = decide_rollback(&config, &RollbackState::default(), &input(0));
            assert_eq!(first, Continue, "required_breaches={required_breaches}");
            let (second, _) = decide_rollback(&config, &state, &input(1_000));
            assert_eq!(second, Rollback, "required_breaches={required_breaches}");
        }
    }

    #[test]
    fn healthy_verdict_clears_accumulated_breaches() {
        // Breaches interrupted by a healthy verdict are not sustained:
        // after the reset, two more breaches are still not enough.
        assert_eq!(
            run(
                1,
                &[
                    (Breach, 0),
                    (Breach, 1_000),
                    (Healthy, 2_000),
                    (Breach, 3_000),
                    (Breach, 4_000),
                ]
            ),
            [Continue, Continue, Continue, Continue, Continue]
        );
    }

    #[test]
    fn breaches_outside_the_window_expire() {
        // The first breach is older than the 60 s window when the third
        // arrives, so only two are inside the window: no rollback. A
        // fourth, with three now inside the window, rolls back.
        assert_eq!(
            run(
                1,
                &[
                    (Breach, 0),
                    (Breach, 50_000),
                    (Breach, 61_000),
                    (Breach, 62_000),
                ]
            ),
            [Continue, Continue, Continue, Rollback]
        );
        // Boundary: a breach exactly one window old still counts.
        assert_eq!(
            run(1, &[(Breach, 0), (Breach, 30_000), (Breach, 60_000)]),
            [Continue, Continue, Rollback]
        );
    }

    #[test]
    fn insufficient_data_pauses_and_counts_as_neither() {
        // Rule 2: insufficient data alone never rolls back and never
        // declares the rollout good; it pauses.
        assert_eq!(
            run(
                1,
                &[
                    (InsufficientData, 0),
                    (InsufficientData, 1_000),
                    (InsufficientData, 2_000),
                ]
            ),
            [Pause, Pause, Pause]
        );
        // It does not clear accumulated breaches either: breach, pause,
        // breach, breach is still a sustained breach.
        assert_eq!(
            run(
                1,
                &[
                    (Breach, 0),
                    (InsufficientData, 1_000),
                    (Breach, 2_000),
                    (Breach, 3_000),
                ]
            ),
            [Continue, Pause, Continue, Rollback]
        );
        // And it does not advance the count: two breaches separated by
        // pauses are still only two.
        assert_eq!(
            run(
                1,
                &[
                    (Breach, 0),
                    (InsufficientData, 1_000),
                    (InsufficientData, 2_000),
                    (Breach, 3_000),
                ]
            ),
            [Continue, Pause, Pause, Continue]
        );
    }

    #[test]
    fn stale_breaches_do_not_survive_a_long_data_outage() {
        // Two breaches, then insufficient data for longer than the window:
        // the stale breaches expire by time, so one fresh breach after
        // the outage is a single breach again, not a sustained one.
        assert_eq!(
            run(
                1,
                &[
                    (Breach, 0),
                    (Breach, 1_000),
                    (InsufficientData, 120_000),
                    (Breach, 121_000),
                ]
            ),
            [Continue, Continue, Pause, Continue]
        );
    }

    #[test]
    fn rollback_is_sticky_for_the_revision() {
        // Rule 3: after the decision, healthy and insufficient verdicts
        // do not un-decide it.
        assert_eq!(
            run(
                1,
                &[
                    (Breach, 0),
                    (Breach, 1_000),
                    (Breach, 2_000),
                    (Healthy, 3_000),
                    (InsufficientData, 4_000),
                    (Healthy, 5_000),
                ]
            ),
            [Continue, Continue, Rollback, Rollback, Rollback, Rollback]
        );
    }

    #[test]
    fn new_revision_resets_state_and_sticky_rollback() {
        // Rule 4: revision 2 starts fresh even though revision 1 rolled
        // back, and needs its own sustained breach.
        let mut state = RollbackState::default();
        for now_ms in [0, 1_000, 2_000] {
            let (_, next) = tick(&state, 1, Breach, now_ms);
            state = next;
        }
        assert!(state.rollback_decided);
        let (decision, state) = tick(&state, 2, Healthy, 3_000);
        assert_eq!(decision, Continue);
        assert_eq!(state.revision, Some(2));
        assert!(!state.rollback_decided);
        assert!(state.breach_times_ms.is_empty());
        // Accumulated breaches also reset: two breaches on revision 2,
        // then revision 3, then one breach is a single breach again.
        let (_, state) = tick(&state, 2, Breach, 4_000);
        let (_, state) = tick(&state, 2, Breach, 5_000);
        let (decision, _) = tick(&state, 3, Breach, 6_000);
        assert_eq!(decision, Continue);
    }

    #[test]
    fn steady_state_is_a_no_op_and_accumulates_nothing() {
        // Rule 5: breaches in steady state neither roll back nor
        // accumulate, so the first breach once the rollout starts is a
        // single breach.
        let steady = |state: &RollbackState, verdict, now_ms| {
            decide_rollback(
                &config(),
                state,
                &RollbackInput {
                    revision: 1,
                    rollout_in_progress: false,
                    verdict,
                    now_ms,
                },
            )
        };
        let mut state = RollbackState::default();
        for now_ms in [0, 1_000, 2_000] {
            let (decision, next) = steady(&state, Breach, now_ms);
            assert_eq!(decision, Continue);
            state = next;
        }
        assert!(state.breach_times_ms.is_empty());
        assert_eq!(tick(&state, 1, Breach, 3_000).0, Continue);

        // A decided rollback is preserved across steady state (the caller
        // may not have acted on it yet) and is still returned when the
        // same revision's rollout is in progress again, while the steady
        // tick itself stays a no-op Continue.
        let mut state = RollbackState::default();
        for now_ms in [0, 1_000, 2_000] {
            state = tick(&state, 1, Breach, now_ms).1;
        }
        let (decision, state) = steady(&state, Healthy, 3_000);
        assert_eq!(decision, Continue);
        assert!(state.rollback_decided);
        assert_eq!(tick(&state, 1, Healthy, 4_000).0, Rollback);
    }

    #[test]
    fn backwards_clock_expires_nothing_and_never_panics() {
        // Breach timestamps in the future relative to now_ms are kept, so
        // a clock step backwards cannot erase a sustained breach.
        assert_eq!(
            run(1, &[(Breach, 50_000), (Breach, 40_000), (Breach, 30_000)]),
            [Continue, Continue, Rollback]
        );
    }

    #[test]
    fn state_is_explicit_and_restart_safe() {
        // The whole decision state is the returned value: resuming from a
        // cloned (e.g. persisted and reloaded) state mid-sequence decides
        // identically to never having stopped.
        let mut state = RollbackState::default();
        state = tick(&state, 7, Breach, 0).1;
        state = tick(&state, 7, Breach, 1_000).1;
        let reloaded = state.clone();
        assert_eq!(reloaded.revision, Some(7));
        assert_eq!(reloaded.breach_times_ms, [0, 1_000]);
        assert_eq!(tick(&reloaded, 7, Breach, 2_000).0, Rollback);
    }
}
