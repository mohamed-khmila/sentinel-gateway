"""Alert de-duplication, escalation and acknowledgement."""
from gateway.alerts import AlertManager, Severity


def test_repeated_triggers_are_deduplicated():
    am = AlertManager()
    for t in range(37):
        am.raise_("d", "node_offline", Severity.WARNING, "d is offline", t)
    open_ = am.open_alerts()
    assert len(open_) == 1 and open_[0]["count"] == 37


def test_escalation_rearms_acknowledged_alert():
    am = AlertManager()
    a = am.raise_("d", "x", Severity.WARNING, "w", 0)
    assert am.acknowledge(a.id)
    am.raise_("d", "x", Severity.CRITICAL, "c", 1)
    o = am.open_alerts()[0]
    assert o["severity"] == "critical" and o["acknowledged"] is False


def test_sinks_receive_lifecycle():
    am = AlertManager()
    seen = []
    am.sinks.append(lambda action, a: seen.append(action))
    am.raise_("d", "x", Severity.INFO, "m", 0)
    am.raise_("d", "x", Severity.INFO, "m", 1)
    am.resolve("d", "x", 2)
    am.resolve("d", "x", 3)  # already resolved: no event
    assert seen == ["raised", "updated", "resolved"]


def test_gap_threshold():
    am = AlertManager(gap_threshold=5)
    am.on_gap("d", 4, 0)
    assert am.open_alerts() == []
    am.on_gap("d", 5, 0)
    assert am.open_alerts()[0]["severity"] == "info"


def test_ordering_critical_first():
    am = AlertManager()
    am.raise_("a", "i", Severity.INFO, "i", 5)
    am.raise_("b", "c", Severity.CRITICAL, "c", 1)
    am.raise_("c", "w", Severity.WARNING, "w", 9)
    assert [a["severity"] for a in am.open_alerts()] == ["critical", "warning", "info"]
