//! Translate the live operator policy into panel inputs.

use crate::config_policy::{ExtraRanking, PanelPolicies, Ranking};
use striatum_core::panel::{ClassPanelPolicy, PanelClass, PanelExtraOrder, PanelOrder};
use striatum_core::{fact_route_key, ExclusionPolicy, ExclusionSpecs, ModelFact};

/// The operator's own policy for a class, when settings name one; otherwise the
/// class runs on `ClassPanelPolicy::default_for_class`.
pub(crate) fn configured_class_policy(
    policies: &PanelPolicies,
    class: PanelClass,
) -> Option<&crate::config_policy::PanelPolicy> {
    match class {
        PanelClass::Audit => &policies.audit,
        PanelClass::DesignReview => &policies.design_review,
        PanelClass::Diagnose => &policies.diagnose,
        PanelClass::Evaluate => &policies.evaluate,
        PanelClass::Explain => &policies.explain,
        PanelClass::Spec => &policies.spec,
        PanelClass::Lab => &policies.lab,
    }
    .as_ref()
}

pub(crate) fn class_policy(policies: &PanelPolicies, class: PanelClass) -> ClassPanelPolicy {
    let Some(policy) = configured_class_policy(policies, class) else {
        return ClassPanelPolicy::default_for_class(class);
    };
    ClassPanelPolicy {
        top_k: usize::from(policy.top_k),
        by: match policy.by {
            Ranking::Iq => PanelOrder::Iq,
            Ranking::Eq => PanelOrder::Eq,
            Ranking::Cost => PanelOrder::Cost,
        },
        extra: usize::from(policy.extra),
        extra_by: policy.extra_by.map(|order| match order {
            ExtraRanking::Random => PanelExtraOrder::Random,
            ExtraRanking::Iq => PanelExtraOrder::Iq,
            ExtraRanking::Eq => PanelExtraOrder::Eq,
            ExtraRanking::Cost => PanelExtraOrder::Cost,
        }),
        floor: policy.floor,
    }
}

/// Panel admission accepts one operator list. Resolve `exclude.all` and the
/// class's group separately, then pass their matching route keys as that list.
/// This prevents `-` exceptions in a group from canceling an `all` exclusion and
/// preserves operator-exclusion rejection reasons instead of hiding candidates.
pub(crate) fn operator_exclusions(
    facts: &[ModelFact],
    all: &[String],
    group: &[String],
) -> Vec<String> {
    let specs = ExclusionSpecs::parse(ExclusionPolicy {
        operator: all,
        ..ExclusionPolicy::default()
    })
    .with_operator_group(group);
    facts
        .iter()
        .map(|fact| fact_route_key(fact))
        .filter(|key| specs.operator_excludes(key))
        .collect()
}
