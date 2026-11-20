//! Join-order rules.
//!
//! Design: `docs/design/query-engine.md` §4.7 and `docs/design/phase1-standalone-mvp.md`
//! decision D3. `DphypJoinReorder` will implement DataFusion's `OptimizerRule`
//! when the rule is written. This scaffold does not depend on DataFusion yet,
//! because nothing here calls it.

/// Limits from the query-engine design. They are not a scheduler.
pub struct DphypJoinReorder;

impl DphypJoinReorder {
    pub const NAME: &'static str = "dphyp_join_reorder";
    pub const MAX_NODES: usize = 16;
    pub const TOP_K: usize = 3;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limits_match_the_design() {
        assert_eq!(DphypJoinReorder::NAME, "dphyp_join_reorder");
        assert_eq!(DphypJoinReorder::MAX_NODES, 16);
        assert_eq!(DphypJoinReorder::TOP_K, 3);
    }
}
