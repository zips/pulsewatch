import json

import pytest

import pulsewatch
from pulsewatch import DAY, Config, ConfigError, Monitor, Result, Store, check_all, load_config

UP = Result(True, 200, 120)
DOWN = Result(False, 503, 90, "expected HTTP 200, got 503")

SHOP = Monitor("shop", "https://shop.test/")
API = Monitor("api", "https://api.test/health", fail_after=1)
CONFIG = Config((SHOP, API))


def scripted(outcomes):
    """A fake probe. `outcomes` maps a monitor name to the results it returns in turn."""
    queues = {name: list(results) for name, results in outcomes.items()}
    return lambda monitor: queues[monitor.name].pop(0)


def test_config_is_validated_field_by_field():
    config = load_config({"monitors": [{"url": "https://a.test"}, {"name": "b", "url": "https://b.test", "contains": "OK"}], "interval": 30})
    assert [m.name for m in config.monitors] == ["https://a.test", "b"] and config.interval == 30
    for bad, text in [
        ({}, "monitors: at least one"),
        ({"monitors": [{"url": "ftp://a"}]}, "monitors[0].url"),
        ({"monitors": [{"url": "https://a.test", "name": "x"}, {"url": "https://b.test", "name": "x"}]}, "used twice"),
        ({"monitors": [{"url": "https://a.test", "retries": 3}]}, "unknown field 'retries'"),
        ({"monitors": [{"url": "https://a.test", "fail_after": 0}]}, "fail_after"),
        ({"monitors": [{"url": "https://a.test", "max_ms": -5}]}, "max_ms"),
        ({"monitors": [{"url": "https://a.test"}], "interval": 1}, "interval"),
    ]:
        with pytest.raises(ConfigError) as caught:
            load_config(bad)
        assert text in str(caught.value)


def test_slow_responses_fail_only_when_a_limit_is_set():
    slow = Result(True, 200, 900)
    limited = Monitor("api", "https://api.test/", max_ms=500)
    judged = pulsewatch.judge_speed(limited, slow)
    assert not judged.ok and judged.error == "took 900ms, limit is 500ms"
    assert pulsewatch.judge_speed(limited, Result(True, 200, 500)).ok
    assert pulsewatch.judge_speed(SHOP, slow) is slow
    assert pulsewatch.judge_speed(limited, DOWN) is DOWN
    assert load_config({"monitors": [{"url": "https://a.test", "max_ms": 800}]}).monitors[0].max_ms == 800


def test_custom_headers_are_validated_and_sent(monkeypatch):
    config = load_config({"monitors": [{"url": "https://a.test", "headers": {"X-Api-Key": "k"}}]})
    assert config.monitors[0].headers == (("X-Api-Key", "k"),)
    with pytest.raises(ConfigError, match="headers"):
        load_config({"monitors": [{"url": "https://a.test", "headers": {"X-Api-Key": 5}}]})

    sent = {}

    class Reply:
        status = 200

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def read(self, size):
            return b""

    def fake_urlopen(request, timeout):
        sent.update(request.header_items())
        return Reply()

    monkeypatch.setattr(pulsewatch.urllib.request, "urlopen", fake_urlopen)
    assert pulsewatch.http_probe(config.monitors[0]).ok
    assert sent["X-api-key"] == "k" and sent["User-agent"].startswith("pulsewatch/")


def test_one_failure_is_not_an_outage_but_two_in_a_row_are():
    store = Store()
    assert store.record(SHOP, 0, UP) is None
    assert store.record(SHOP, 60, DOWN) is None and store.is_up("shop")
    event = store.record(SHOP, 120, DOWN)
    assert event and not event.up and event.detail == DOWN.error and not store.is_up("shop")
    assert store.record(SHOP, 180, DOWN) is None  # already down: no second alert


def test_a_pass_between_failures_resets_the_count():
    store = Store()
    for at, result in enumerate([DOWN, UP, DOWN, UP, DOWN]):
        assert store.record(SHOP, at, result) is None
    assert store.is_up("shop")


def test_recovery_reports_how_long_the_outage_lasted():
    store = Store()
    store.record(API, 1000, DOWN)
    event = store.record(API, 1000 + 3725, UP)
    assert event.up and event.down_seconds == 3725
    assert pulsewatch.message(event) == "RECOVERED: api is back up after 1h 2m. https://api.test/health"


@pytest.mark.parametrize("seconds, text", [(45, "45s"), (125, "2m 5s"), (3725, "1h 2m"), (2 * DAY + 3 * 3600, "2d 3h")])
def test_duration(seconds, text):
    assert pulsewatch.duration(seconds) == text


def test_check_all_notifies_once_per_change_and_survives_a_broken_alert(capsys):
    store, sent = Store(), []
    probe = scripted({"shop": [UP, UP, UP], "api": [DOWN, DOWN, UP]})
    assert [e.monitor for e in check_all(CONFIG, store, probe, 0, sent.append)] == ["api"]
    assert check_all(CONFIG, store, probe, 60, sent.append) == []

    def broken(event):
        raise OSError("webhook unreachable")

    assert len(check_all(CONFIG, store, probe, 120, broken)) == 1
    assert "alert failed" in capsys.readouterr().err
    assert [e.up for e in sent] == [False] and store.is_up("api")


def test_uptime_latency_and_window():
    store = Store()
    for at, result in enumerate([UP, UP, DOWN, Result(True, 200, 300)]):
        store.record(SHOP, at * 3600, result)
    assert store.uptime("shop", 0) == 75.0
    assert store.uptime("shop", 3 * 3600) == 100.0
    assert store.latency("shop", 0) == 120
    assert store.uptime("api", 0) is None and store.latency("api", 0) is None


def test_daily_buckets_run_oldest_to_newest():
    store, now = Store(), 10 * DAY
    store.record(SHOP, now - 2.5 * DAY, DOWN)
    store.record(SHOP, now - 2.4 * DAY, UP)
    store.record(SHOP, now - 0.1 * DAY, UP)
    store.record(SHOP, now, UP)
    assert store.daily("shop", now, 4) == [None, 50.0, None, 100.0]


def test_old_checks_are_pruned_after_the_retention_period():
    store = Store()
    config = Config((SHOP,), retention_days=7)
    check_all(config, store, lambda m: UP, 0)
    check_all(config, store, lambda m: UP, 8 * DAY)
    assert store.db.execute("SELECT COUNT(*) FROM checks").fetchone()[0] == 1


def test_status_table_and_page():
    store = Store()
    check_all(CONFIG, store, scripted({"shop": [UP], "api": [DOWN]}), 5 * DAY)
    table = pulsewatch.to_table(pulsewatch.status_rows(CONFIG, store, 5 * DAY))
    assert table.splitlines()[1].split() == ["shop", "up", "100.00%", "100.00%", "120ms"]
    assert "DOWN" in table and DOWN.error in table

    page = pulsewatch.render_page(Config((Monitor("<b>shop</b>", "https://shop.test/"),)), Store(), 5 * DAY)
    assert "No checks have run yet" in page and "&lt;b&gt;shop&lt;/b&gt;" in page and "<b>shop" not in page
    page = pulsewatch.render_page(CONFIG, store, 5 * DAY, title="Acme status")
    assert "1 of 2 services are down" in page and page.count("<i style") == 60 and "<script" not in page


def test_status_page_can_reload_itself():
    page = pulsewatch.render_page(CONFIG, Store(), DAY, refresh=60)
    assert '<meta http-equiv="refresh" content="60">' in page
    assert "http-equiv" not in pulsewatch.render_page(CONFIG, Store(), DAY)


def test_webhook_posts_slack_shaped_json(monkeypatch):
    seen = {}

    class Reply:
        def close(self):
            pass

    def fake_urlopen(request, timeout):
        seen.update(url=request.full_url, body=json.loads(request.data))
        return Reply()

    monkeypatch.setattr(pulsewatch.urllib.request, "urlopen", fake_urlopen)
    pulsewatch.webhook_notifier("https://hooks.test/x")(pulsewatch.Event("api", "https://api.test/health", False, 0, "timed out"))
    assert seen == {"url": "https://hooks.test/x", "body": {"text": "DOWN: api is failing: timed out. https://api.test/health"}}


def test_only_limits_the_run_to_one_monitor(tmp_path, capsys):
    config = tmp_path / "pulsewatch.json"
    config.write_text(json.dumps({"monitors": [{"name": "api", "url": "https://api.test/"}, {"name": "shop", "url": "https://shop.test/"}]}))
    common = ["-c", str(config), "--db", str(tmp_path / "p.db")]
    probed = []

    def probe(monitor):
        probed.append(monitor.name)
        return UP

    assert pulsewatch.main(["check", "--only", "shop", *common], probe=probe, clock=lambda: 1.0) == 0
    assert probed == ["shop"]
    assert pulsewatch.main(["check", "--only", "nope", *common], probe=probe) == 2
    assert "no monitor is named 'nope'" in capsys.readouterr().err


def test_cli_check_status_and_page(tmp_path, capsys):
    config = tmp_path / "pulsewatch.json"
    config.write_text(json.dumps({"monitors": [{"name": "api", "url": "https://api.test/health", "fail_after": 1}]}))
    common = ["-c", str(config), "--db", str(tmp_path / "p.db")]

    assert pulsewatch.main(["check", *common], probe=lambda m: DOWN, clock=lambda: 100.0) == 1
    assert "DOWN: api" in capsys.readouterr().out
    assert pulsewatch.main(["check", *common], probe=lambda m: UP, clock=lambda: 400.0) == 0
    assert "RECOVERED: api is back up after 5m 0s" in capsys.readouterr().out

    assert pulsewatch.main(["status", "--json", *common], clock=lambda: 500.0) == 0
    assert json.loads(capsys.readouterr().out)[0]["uptime_24h"] == 50.0

    out = tmp_path / "status.html"
    assert pulsewatch.main(["page", "-o", str(out), *common], clock=lambda: 500.0) == 0
    assert "All services are up" in out.read_text()
    assert pulsewatch.main(["check", "-c", str(tmp_path / "none.json")]) == 2
