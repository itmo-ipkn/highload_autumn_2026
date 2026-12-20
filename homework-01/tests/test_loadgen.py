from loadgen.main import OPERATIONS, operation_for


def test_load_plan_covers_every_operation_on_both_instances() -> None:
    plan = {(index % 2, operation_for(index, 2)) for index in range(len(OPERATIONS) * 2)}

    assert plan == {
        (instance, operation)
        for instance in (0, 1)
        for operation in ("create", "read", "update", "missing")
    }


def test_load_plan_has_four_percent_missing_item_requests() -> None:
    operations = [operation_for(index, 2) for index in range(len(OPERATIONS) * 2)]

    assert operations.count("missing") / len(operations) == 0.04
