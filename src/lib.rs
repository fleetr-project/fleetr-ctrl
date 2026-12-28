//! Controllers: Deployment reconcile, node lease expiry, dependsOn resolution.

pub mod deps;
pub mod evacuate;
pub mod plan;
pub mod reconcile;
pub mod rollback;

pub use deps::{dependency_problems, DependencyProblem, ProblemKind};
pub use evacuate::{
    plan_evacuation, risk_score, BlockedPod, BlockedReason, EvacuateConfig, EvacuateInput,
    EvacuateState, EvacuationPlan, NodeRiskInput, PodMove, PodPlacement,
};
pub use plan::{plan, Plan, Proposed};
pub use reconcile::{reconcile, Action, ScaleToZeroInput, State};
pub use rollback::{
    decide_rollback, AnalysisVerdict, RollbackConfig, RollbackDecision, RollbackInput,
    RollbackState,
};
