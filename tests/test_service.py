"""End-to-end behaviour of the gateway core with a fake clock and no network."""
from .conftest import T0, telemetry

P = "vibesentinel"


def tele(gw, clock, dev="vs-000001", seq=1, **kw):
    gw.handle(f"{P}/{dev}/telemetry", telemetry(dev=dev, seq=seq, ts=clock(), **kw))


def test_telemetry_is_stored_and_device_registered(gw, clock):
    for i in range(1, 6):
        tele(gw, clock, seq=i)
        clock.advance(60)
    d = gw.fleet.devices["vs-000001"]
    assert d.records == 5 and d.state.value == "normal"
    assert gw.store.stats().raw_rows == 5
    assert len(gw.store.history("vs-000001", T0)) == 5
    assert gw.store.hourly("vs-000001", T0 - 3_600_000)[0]["n"] == 5


def test_duplicates_are_counted_not_stored(gw, clock):
    tele(gw, clock, seq=1)
    tele(gw, clock, seq=1)
    assert gw.store.stats().raw_rows == 1
    assert gw.fleet.devices["vs-000001"].duplicates == 1


def test_gap_is_recorded_and_alerted(gw, clock):
    tele(gw, clock, seq=1)
    tele(gw, clock, seq=12)
    st = gw.store.stats()
    assert (st.gap_events, st.missing_records) == (1, 10)
    assert any(a["rule"] == "data_loss" for a in gw.alerts.open_alerts())


def test_state_alerts_escalate_and_resolve(gw, clock):
    tele(gw, clock, seq=1, state="normal")
    tele(gw, clock, seq=2, state="warning", hidx=1.3)
    assert [a["rule"] for a in gw.alerts.open_alerts()] == ["machine_warning"]
    tele(gw, clock, seq=3, state="alarm", hidx=3.5)
    assert [a["rule"] for a in gw.alerts.open_alerts()] == ["machine_alarm"]
    tele(gw, clock, seq=4, state="normal", hidx=0.4)
    assert gw.alerts.open_alerts() == []
    assert len(gw.alerts.recent_closed()) == 2


def test_last_will_raises_offline_alert_and_reconnect_resolves(gw, clock):
    tele(gw, clock, seq=1)
    gw.handle(f"{P}/vs-000001/status", b"offline")
    assert any(a["rule"] == "node_offline" for a in gw.alerts.open_alerts())
    gw.handle(f"{P}/vs-000001/status", b"online")
    tele(gw, clock, seq=0)  # rebooted: counter restarted, must not be called a duplicate
    assert gw.store.stats().raw_rows == 2
    assert gw.alerts.open_alerts() == []
    assert gw.fleet.devices["vs-000001"].reboots == 1


def test_silent_node_detected_by_heartbeat_timeout(gw, clock):
    tele(gw, clock, seq=1)
    clock.advance(gw.cfg.heartbeat_timeout_s + 1)
    gw.tick()
    alerts = gw.alerts.open_alerts()
    assert alerts and alerts[0]["message"].endswith("is silent")


def test_bad_payloads_are_rejected_and_counted(gw, clock):
    gw.handle(f"{P}/vs-000001/telemetry", b"garbage")
    gw.handle(f"{P}/vs-000002/telemetry", telemetry(dev="vs-000001"))  # topic/payload mismatch
    assert gw.rejected == 2 and gw.store.stats().raw_rows == 0


def test_unsynced_clock_replaced_by_gateway_time(gw, clock):
    gw.handle(f"{P}/vs-000001/telemetry", telemetry(seq=1, ts=42_000))
    row = gw.store.history("vs-000001", 0)[0]
    assert row["ts"] == clock() and row["synced"] == 0


def test_rollout_end_to_end_with_alarm_interlock(gw, clock):
    for _i, dev in enumerate(["vs-a", "vs-b", "vs-c", "vs-d"]):
        tele(gw, clock, dev=dev, seq=1, state="alarm" if dev == "vs-d" else "normal")
    from gateway.rollout import RolloutPlan
    r = gw.start_rollout(RolloutPlan("https://fw/v2.bin", "2.0", waves=[1.0]))
    targets = [d for d, _ in gw.sent]
    assert "vs-d" not in targets and len(targets) == 3
    assert all(p == {"ota": "https://fw/v2.bin"} for _, p in gw.sent)
    for dev in targets:
        gw.handle(f"{P}/{dev}/event", b'{"event":"ota_confirmed"}')
    assert r.state.value == "completed" and r.counts()["skipped"] == 1


def test_only_one_rollout_at_a_time(gw, clock):
    tele(gw, clock, dev="vs-a", seq=1)
    from gateway.rollout import RolloutPlan
    gw.start_rollout(RolloutPlan("https://fw/v2.bin", "2.0", waves=[1.0]))
    try:
        gw.start_rollout(RolloutPlan("https://fw/v3.bin", "3.0", waves=[1.0]))
        raise AssertionError("second rollout accepted")
    except ValueError:
        pass


def test_ota_failed_event_raises_alert(gw, clock):
    tele(gw, clock, seq=1)
    gw.handle(f"{P}/vs-000001/event", b'{"event":"ota_failed","err":"ESP_ERR_HTTP_CONNECT"}')
    assert any(a["rule"] == "ota_failed" for a in gw.alerts.open_alerts())


def test_retention(gw, clock):
    tele(gw, clock, seq=1)
    clock.advance(49 * 3600)
    tele(gw, clock, seq=2)
    raw, _ = gw.housekeeping()
    assert raw == 1 and gw.store.stats().raw_rows == 1


def test_fast_reboot_without_last_will_is_handled(gw, clock):
    """A node that reboots before the broker notices still announces 'online'."""
    for i in range(1, 100):
        tele(gw, clock, seq=i)
    gw.handle(f"{P}/vs-000001/status", b"online")  # new session, no 'offline' in between
    for i in range(1, 20):
        tele(gw, clock, seq=i)  # counter restarted: must not be treated as duplicates
    d = gw.fleet.devices["vs-000001"]
    assert d.duplicates == 0 and d.records == 118
