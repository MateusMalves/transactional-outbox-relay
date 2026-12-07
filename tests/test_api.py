def test_health_and_correlation_id(client):
    response = client.get("/health", headers={"X-Correlation-ID": "corr-123"})
    assert response.status_code == 200
    assert response.headers["X-Correlation-ID"] == "corr-123"
    generated = client.get("/health")
    assert generated.headers["X-Correlation-ID"]


def test_create_confirm_and_metrics_flow(client):
    created = client.post(
        "/orders", json={"customer_reference": "cust-1", "amount_cents": 12990}
    )
    assert created.status_code == 201
    order_id = created.json()["id"]

    metrics = client.get("/metrics").json()
    assert metrics["outbox_events"] == {
        "pending": 1,
        "processing": 0,
        "published": 0,
        "dead": 0,
    }
    assert metrics["oldest_pending_age_seconds"] is not None

    relayed = client.post("/relay/run-once").json()
    assert relayed == {
        "published": 1,
        "failed": 0,
        "dead": 0,
        "recovered_leases": 0,
    }

    confirmed = client.post(f"/orders/{order_id}/confirm")
    assert confirmed.status_code == 200
    assert confirmed.json()["status"] == "confirmed"
    assert confirmed.json()["version"] == 2

    events = client.get("/outbox/events").json()["items"]
    assert [e["event_type"] for e in events] == ["order.created", "order.confirmed"]
    assert events[0]["status"] == "published"
    assert events[1]["status"] == "pending"


def test_error_format_is_standardized(client):
    missing = client.get("/orders/nope")
    assert missing.status_code == 404
    assert missing.json()["error"]["code"] == "order_not_found"

    invalid = client.post(
        "/orders", json={"customer_reference": "cust-1", "amount_cents": 0}
    )
    assert invalid.status_code == 422
    assert invalid.json()["error"]["code"] == "validation_error"

    created = client.post(
        "/orders", json={"customer_reference": "cust-1", "amount_cents": 100}
    ).json()
    client.post(f"/orders/{created['id']}/cancel")
    conflict = client.post(f"/orders/{created['id']}/confirm")
    assert conflict.status_code == 409
    assert conflict.json()["error"]["code"] == "invalid_transition"
