from conftest import sample_new_sta, sample_snapshot

from langgraph_sta_recovery.nodes.planning import build_removal_plan


def test_plan_removes_targets_and_resets_only_surviving_boxes() -> None:
    plan = build_removal_plan(
        exception_id="EX-1",
        proposal_version=1,
        snapshot=sample_snapshot(),
        new_sta=sample_new_sta(),
        target_skus=("SKU-A",),
    )

    assert plan.delete_product_ids == (101,)
    assert plan.delete_detail_ids == (201,)
    assert plan.delete_empty_box_ids == (301,)
    assert plan.retained_product_ids == (102,)
    assert plan.reset_box_ids == (302,)
