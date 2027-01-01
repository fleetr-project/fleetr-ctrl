//! Controllers: Deployment reconcile, node lease expiry, dependsOn resolution.

pub mod deps;
pub mod evacuate;
pub mod pack;
pub mod plan;
pub mod reconcile;
pub mod rollback;
pub mod volume;

pub use deps::{dependency_problems, DependencyProblem, ProblemKind};
pub use evacuate::{
    plan_evacuation, risk_score, BlockedPod, BlockedReason, EvacuateConfig, EvacuateInput,
    EvacuateState, EvacuationPlan, NodeRiskInput, PodMove, PodPlacement,
};
pub use pack::{
    plan_packing, BlockedNode, MoveCost, PackBlockReason, PackConfig, PackDimension, PackInput,
    PackMove, PackNode, PackPod, PackingPlan,
};
pub use plan::{plan, Plan, Proposed};
pub use reconcile::{
    reconcile, reconcile_with_analysis, Action, RolloutAnalysisInput, ScaleToZeroInput, State,
};
pub use rollback::{
    decide_rollback, AnalysisVerdict, RollbackConfig, RollbackDecision, RollbackInput,
    RollbackState,
};
pub use volume::{
    plan_volume_scrub_repairs, plan_volume_status, plan_volumes, ScrubRepairConfig, UnplacedVolume,
    VolumeAction, VolumePlan, VolumeRepairAction, VolumeRepairPlan, VolumeReplicaReport,
    VolumeScrubReport, VolumeStatusAction,
};
