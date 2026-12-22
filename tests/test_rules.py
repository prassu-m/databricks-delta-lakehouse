from lakehouse.rules import latest_valid_events, validate_event


def event(**overrides):
    base = {
        "order_id": "ord-1001",
        "customer_id": "cust-001",
        "operation": "upsert",
        "status": "paid",
        "amount": 129.99,
        "order_date": "2026-12-20",
        "event_timestamp": "2026-12-20T10:00:00Z",
        "sequence": 1,
    }
    base.update(overrides)
    return base


def test_validate_event_accepts_valid_event():
    assert validate_event(event()) == []


def test_validate_event_reports_bad_amount_and_status():
    errors = validate_event(event(amount=-1, status="unknown"))
    assert "negative amount" in errors
    assert "invalid status" in errors


def test_latest_valid_events_keeps_newest_update():
    rows = latest_valid_events(
        [
            event(status="created", amount=100.00, sequence=1),
            event(
                status="completed",
                amount=129.99,
                event_timestamp="2026-12-20T11:00:00Z",
                sequence=2,
            ),
        ]
    )
    assert len(rows) == 1
    assert rows[0]["status"] == "completed"
    assert rows[0]["amount"] == 129.99


def test_latest_valid_events_excludes_deleted_order():
    rows = latest_valid_events(
        [
            event(sequence=1),
            event(
                operation="delete",
                event_timestamp="2026-12-20T12:00:00Z",
                sequence=2,
            ),
        ]
    )
    assert rows == []


def test_latest_valid_events_ignores_invalid_newer_event():
    rows = latest_valid_events(
        [
            event(status="paid", sequence=1),
            event(
                amount=-5,
                event_timestamp="2026-12-20T12:00:00Z",
                sequence=2,
            ),
        ]
    )
    assert len(rows) == 1
    assert rows[0]["amount"] == 129.99
