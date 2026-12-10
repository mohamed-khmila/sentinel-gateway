"""Staged OTA rollout state machine, driven by a fake clock."""
import pytest

from gateway.rollout import NodeOta, Rollout, RolloutPlan, RolloutState

T = 1_000_000


def make(n=20, eligible=lambda d: (True, ""), **plan):
    sent = []
    p = RolloutPlan("https://fw.example.com/v2.bin", "2.0.0", **plan)
    r = Rollout(p, [f"d{i:02d}" for i in range(n)], lambda dev, pl: sent.append(dev), eligible, T)
    return r, sent


def confirm_all(r, sent, now, upto=None):
    for dev in sent[:upto]:
        r.on_event(dev, "ota_confirmed", now)


def test_waves_progress_with_soak_and_complete():
    r, sent = make(20, waves=[0.1, 0.5, 1.0], soak_s=60)
    assert len(sent) == 2 and r.state == RolloutState.RUNNING  # 10 % canary
    confirm_all(r, sent, T + 1000)
    assert r.state == RolloutState.SOAKING
    r.tick(T + 30_000)
    assert len(sent) == 2  # still soaking
    r.tick(T + 62_000)
    assert len(sent) == 10 and r.wave == 1
    confirm_all(r, sent, T + 70_000)
    r.tick(T + 140_000)
    assert len(sent) == 20
    confirm_all(r, sent, T + 150_000)
    assert r.state == RolloutState.COMPLETED
    assert r.counts()["confirmed"] == 20
    assert len(set(sent)) == 20  # nobody updated twice


def test_halts_when_canaries_fail():
    r, sent = make(20, waves=[0.2, 1.0], max_failure_ratio=0.25)
    assert len(sent) == 4
    r.on_event(sent[0], "ota_failed", T + 1, "ESP_ERR_OTA_VALIDATE_FAILED")
    assert r.state == RolloutState.RUNNING  # 1/4 = 25 %: within budget
    r.on_event(sent[1], "ota_failed", T + 2)
    assert r.state == RolloutState.HALTED and "2/4" in r.reason
    r.tick(T + 10**9)
    assert len(sent) == 4  # the rest of the fleet was never touched


def test_silent_rollback_counts_as_timeout():
    r, sent = make(10, waves=[0.2, 1.0], wave_timeout_s=300, max_failure_ratio=0.0)
    r.on_event(sent[0], "ota_confirmed", T + 1000)
    r.on_event(sent[1], "ota_rebooting", T + 2000)  # ...and never confirms (bootloader reverted)
    r.tick(T + 299_000)
    assert r.state == RolloutState.RUNNING
    r.tick(T + 301_000)
    assert r.nodes[sent[1]].status == NodeOta.TIMEOUT
    assert r.state == RolloutState.HALTED


def test_nodes_in_alarm_are_never_updated():
    alarm = {"d00", "d01", "d02"}
    r, sent = make(10, eligible=lambda d: (d not in alarm, "machine in ALARM"), waves=[1.0])
    assert not alarm & set(sent)
    assert len(sent) == 7
    confirm_all(r, sent, T + 1)
    assert r.state == RolloutState.COMPLETED
    assert r.counts()["skipped"] == 3
    assert r.nodes["d00"].detail == "machine in ALARM"


def test_ineligible_canary_is_deferred_not_skipped():
    offline = {"d00", "d01", "d02", "d03", "d04", "d05", "d06", "d07", "d08", "d09"}
    state = {"offline": set(offline)}
    r, sent = make(10, eligible=lambda d: (d not in state["offline"], "node is offline"),
                   waves=[0.5, 1.0], soak_s=0)
    assert sent == []                      # nobody eligible for the canary wave
    state["offline"].clear()               # fleet comes back online
    r.tick(T + 1)                          # empty wave completes -> soak (0 s)
    r.tick(T + 2)                          # next (final) wave starts
    assert len(sent) == 10


def test_abort_stops_everything():
    r, sent = make(10, waves=[0.2, 1.0])
    r.abort()
    confirm_all(r, sent, T + 1)
    r.tick(T + 10**9)
    assert r.state == RolloutState.ABORTED and len(sent) == 2


@pytest.mark.parametrize("plan", [
    dict(url="http://insecure/fw.bin"), dict(waves=[0.5, 0.2, 1.0]), dict(waves=[0.1, 0.5]),
    dict(max_failure_ratio=1.5),
])
def test_invalid_plans_rejected(plan):
    args = dict(url="https://x/fw.bin", version="1") | plan
    with pytest.raises(ValueError):
        Rollout(RolloutPlan(**args), ["a"], lambda *_: None, lambda d: (True, ""), T)
