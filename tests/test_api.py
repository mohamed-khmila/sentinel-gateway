"""HTTP API through FastAPI's test client."""
from fastapi.testclient import TestClient

from gateway.api import create_app

from .conftest import telemetry


def client(gw):
    return TestClient(create_app(gw))


def test_health_and_overview(gw, clock):
    c = client(gw)
    assert c.get("/healthz").json()["ok"] is True
    gw.handle("vibesentinel/vs-1/telemetry", telemetry(dev="vs-1", ts=clock()))
    o = c.get("/api/overview").json()
    assert o["summary"]["devices"] == 1 and o["store"]["raw_rows"] == 1


def test_devices_and_history(gw, clock):
    gw.handle("vibesentinel/vs-1/telemetry", telemetry(dev="vs-1", ts=clock(), hidx=0.8))
    c = client(gw)
    devs = c.get("/api/devices").json()
    assert devs[0]["dev"] == "vs-1" and devs[0]["liveness"] == "online" and devs[0]["history"] == [0.8]
    assert len(c.get("/api/devices/vs-1/history").json()) == 1
    assert c.get("/api/devices/vs-1/history?rollup=1").json()[0]["n"] == 1
    assert c.get("/api/devices/nope/history").status_code == 404


def test_rollout_lifecycle_over_http(gw, clock):
    gw.handle("vibesentinel/vs-1/telemetry", telemetry(dev="vs-1", ts=clock()))
    c = client(gw)
    bad = c.post("/api/rollouts", json={"url": "http://x/fw.bin", "version": "2"})
    assert bad.status_code == 400 and "https" in bad.json()["detail"]
    r = c.post("/api/rollouts", json={"url": "https://x/fw.bin", "version": "2", "waves": [1.0]})
    assert r.status_code == 201 and r.json()["counts"]["sent"] == 1
    rid = r.json()["id"]
    assert c.post(f"/api/rollouts/{rid}/abort").json()["state"] == "aborted"
    assert c.get("/api/rollouts").json()[0]["id"] == rid


def test_alert_ack(gw, clock):
    gw.handle("vibesentinel/vs-1/telemetry", telemetry(dev="vs-1", ts=clock(), state="alarm"))
    c = client(gw)
    a = c.get("/api/alerts").json()["open"][0]
    assert c.post(f"/api/alerts/{a['id']}/ack").json()["ok"]
    assert c.post("/api/alerts/9999/ack").status_code == 404


def test_dashboard_served(gw):
    c = client(gw)
    r = c.get("/")
    assert r.status_code == 200 and "Sentinel Gateway" in r.text
    assert c.get("/static/app.js").status_code == 200
