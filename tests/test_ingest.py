"""Sequence tracking, timestamps, topics and payload validation."""
import pytest

from gateway.ingest import (
    PayloadError,
    SequenceTracker,
    SeqVerdict,
    Topic,
    normalize_timestamp,
    parse_event,
    parse_telemetry,
)

from .conftest import T0, telemetry


def test_in_order_gap_duplicate_and_late_records():
    s = SequenceTracker()
    assert s.observe("a", 10).verdict == SeqVerdict.FIRST
    assert s.observe("a", 11).verdict == SeqVerdict.IN_ORDER
    r = s.observe("a", 15)
    assert (r.verdict, r.missing) == (SeqVerdict.GAP, 3)
    assert s.observe("a", 13).verdict == SeqVerdict.IN_ORDER  # late, never seen: keep it
    assert s.observe("a", 13).verdict == SeqVerdict.DUPLICATE
    assert s.observe("a", 11).verdict == SeqVerdict.DUPLICATE  # QoS 1 redelivery


def test_devices_are_independent():
    s = SequenceTracker()
    s.observe("a", 1)
    assert s.observe("b", 1).verdict == SeqVerdict.FIRST


def test_large_backwards_jump_is_a_reset():
    s = SequenceTracker(reset_window=100)
    s.observe("a", 5000)
    assert s.observe("a", 3).verdict == SeqVerdict.RESET
    assert s.observe("a", 4).verdict == SeqVerdict.IN_ORDER


def test_forget_starts_afresh_after_reconnect():
    s = SequenceTracker()
    for i in range(1, 50):
        s.observe("a", i)
    s.forget("a")
    assert s.observe("a", 0).verdict == SeqVerdict.FIRST  # rebooted node restarts at 0


def test_seen_window_is_bounded():
    s = SequenceTracker(window=16)
    for i in range(1000):
        s.observe("a", i)
    assert len(s._seen["a"]) <= 17


def test_timestamp_normalization():
    assert normalize_timestamp(T0, T0 + 5) == (T0, True)
    assert normalize_timestamp(123_456, T0) == (T0, False)  # node uptime before SNTP


@pytest.mark.parametrize("topic,ok", [
    ("vibesentinel/vs-1/telemetry", True), ("vibesentinel/vs-1/status", True),
    ("other/vs-1/telemetry", False), ("vibesentinel//telemetry", False),
    ("vibesentinel/vs-1/unknown", False), ("vibesentinel/vs-1/telemetry/x", False),
])
def test_topic_parsing(topic, ok):
    assert (Topic.parse(topic, "vibesentinel") is not None) == ok


def test_valid_telemetry_parses_with_aliases():
    t = parse_telemetry(telemetry(hidx=1.25))
    assert t.health_index == 1.25 and t.threshold == 1.2755 and t.state.value == "normal"


def test_firmware_null_for_nan_is_accepted():
    t = parse_telemetry(telemetry().replace(b'"score": 0.05', b'"score": null'))
    assert t.score is None


@pytest.mark.parametrize("payload", [
    b"not json", b"{}", b"\xff\xfe",
    telemetry(state="exploded"),
    telemetry(dev="bad id with spaces"),
    telemetry().replace(b'"band3": 0.16', b'"band3": 7.0'),   # fraction > 1
    telemetry().replace(b'"rms": 0.03', b'"rms": -1'),          # negative RMS
    telemetry().replace(b'"band3": 0.16', b'"band3": 0.16, "evil": 1'),  # unknown feature
])
def test_invalid_telemetry_is_rejected(payload):
    with pytest.raises(PayloadError):
        parse_telemetry(payload)


def test_events():
    assert parse_event(b'{"event":"ota_failed","err":"X"}').err == "X"
    with pytest.raises(PayloadError):
        parse_event(b'{"no_event":1}')
