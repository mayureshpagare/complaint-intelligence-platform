from src.ingest.create_indexes import plan_stages


def test_finds_index_scan_below_fetch():
    plan = {"stage": "FETCH", "inputStage": {"stage": "IXSCAN"}}
    assert plan_stages(plan) == ["FETCH", "IXSCAN"]


def test_finds_stages_inside_query_plan():
    plan = {"queryPlan": {"stage": "COLLSCAN"}, "slotBasedPlan": {}}
    assert plan_stages(plan) == ["COLLSCAN"]