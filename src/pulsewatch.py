"""pulsewatch: check that your sites are up, alert when one goes down, publish a status page.

One file, standard library only, state in a single SQLite database. Run it from
cron with `pulsewatch check`, or leave `pulsewatch run` going.
"""

from __future__ import annotations

import argparse
import html
import json
import sqlite3
import sys
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Callable

__version__ = "0.1.0"

DAY = 86_400


class ConfigError(ValueError):
    """The config file is wrong. The message names the field."""


@dataclass(frozen=True)
class Monitor:
    name: str
    url: str
    expect_status: int = 200
    contains: str = ""  # text the page must include
    timeout: float = 10.0
    fail_after: int = 2  # failed checks in a row before the monitor counts as down
    max_ms: int = 0  # a slower response fails the check; 0 means no limit
    headers: tuple[tuple[str, str], ...] = ()  # extra request headers


@dataclass(frozen=True)
class Config:
    monitors: tuple[Monitor, ...]
    webhook: str = ""
    interval: int = 60
    retention_days: int = 90


@dataclass(frozen=True)
class Result:
    ok: bool
    status: int  # 0 when the request never completed
    ms: int
    error: str = ""


@dataclass(frozen=True)
class Event:
    """A monitor changed state."""

    monitor: str
    url: str
    up: bool
    at: float
    detail: str
    down_seconds: int = 0  # how long the outage lasted, on recovery


Probe = Callable[[Monitor], Result]
Notify = Callable[[Event], None]


def load_config(data: object) -> Config:
    if not isinstance(data, dict):
        raise ConfigError("config: expected an object")
    raw = data.get("monitors")
    if not isinstance(raw, list) or not raw:
        raise ConfigError("monitors: at least one monitor is required")
    monitors, names = [], set()
    for index, item in enumerate(raw):
        where = f"monitors[{index}]"
        if not isinstance(item, dict):
            raise ConfigError(f"{where}: expected an object")
        url = item.get("url")
        if not isinstance(url, str) or not url.startswith(("http://", "https://")):
            raise ConfigError(f"{where}.url: expected an http(s) URL")
        name = item.get("name", url)
        if not isinstance(name, str) or not name.strip():
            raise ConfigError(f"{where}.name: expected text")
        if name in names:
            raise ConfigError(f"{where}.name: {name!r} is used twice")
        names.add(name)
        unknown = set(item) - {"name", "url", "expect_status", "contains", "timeout", "fail_after", "max_ms", "headers"}
        if unknown:
            raise ConfigError(f"{where}: unknown field {sorted(unknown)[0]!r}")
        fail_after = item.get("fail_after", 2)
        if not isinstance(fail_after, int) or fail_after < 1:
            raise ConfigError(f"{where}.fail_after: expected a whole number, 1 or more")
        raw_headers = item.get("headers", {})
        if not isinstance(raw_headers, dict) or not all(isinstance(k, str) and isinstance(v, str) for k, v in raw_headers.items()):
            raise ConfigError(f"{where}.headers: expected an object of text values")
        headers = tuple(sorted(raw_headers.items()))
        max_ms = item.get("max_ms", 0)
        if not isinstance(max_ms, int) or isinstance(max_ms, bool) or max_ms < 0:
            raise ConfigError(f"{where}.max_ms: expected milliseconds, 0 or more")
        monitors.append(
            Monitor(name, url, int(item.get("expect_status", 200)), str(item.get("contains", "")), float(item.get("timeout", 10)), fail_after, max_ms, headers)
        )
    interval = data.get("interval", 60)
    if not isinstance(interval, int) or interval < 5:
        raise ConfigError("interval: expected seconds, 5 or more")
    return Config(tuple(monitors), str(data.get("webhook", "")), interval, int(data.get("retention_days", 90)))


def http_probe(monitor: Monitor) -> Result:
    """The real check. Never raises: every failure comes back as a Result."""
    request = urllib.request.Request(monitor.url, headers={"User-Agent": f"pulsewatch/{__version__}", **dict(monitor.headers)})
    started = time.monotonic()

    def elapsed() -> int:
        return round((time.monotonic() - started) * 1000)

    try:
        with urllib.request.urlopen(request, timeout=monitor.timeout) as reply:
            body = reply.read(1_000_000).decode("utf-8", "replace") if monitor.contains else ""
            status = reply.status
    except urllib.error.HTTPError as exc:
        status, body = exc.code, ""
    except (urllib.error.URLError, TimeoutError, OSError, ValueError) as exc:
        return Result(False, 0, elapsed(), str(getattr(exc, "reason", exc))[:200])
    if status != monitor.expect_status:
        return Result(False, status, elapsed(), f"expected HTTP {monitor.expect_status}, got {status}")
    if monitor.contains and monitor.contains not in body:
        return Result(False, status, elapsed(), f"page does not contain {monitor.contains!r}")
    return judge_speed(monitor, Result(True, status, elapsed()))


def judge_speed(monitor: Monitor, result: Result) -> Result:
    """Turn a passing check into a failure when it was slower than the monitor allows."""
    if result.ok and monitor.max_ms and result.ms > monitor.max_ms:
        return Result(False, result.status, result.ms, f"took {result.ms}ms, limit is {monitor.max_ms}ms")
    return result


class Store:
    """Check history and each monitor's current state, in SQLite."""

    def __init__(self, path: str = ":memory:") -> None:
        self.db = sqlite3.connect(path)
        self.db.executescript(
            """
            CREATE TABLE IF NOT EXISTS checks (
                monitor TEXT NOT NULL, at REAL NOT NULL, ok INTEGER NOT NULL,
                status INTEGER NOT NULL, ms INTEGER NOT NULL, error TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS checks_by_monitor ON checks (monitor, at);
            CREATE TABLE IF NOT EXISTS state (
                monitor TEXT PRIMARY KEY, up INTEGER NOT NULL, since REAL NOT NULL, failures INTEGER NOT NULL
            );
            """
        )

    def record(self, monitor: Monitor, at: float, result: Result) -> Event | None:
        """Save a check. Returns an Event when it tips the monitor up or down."""
        with self.db:
            self.db.execute("INSERT INTO checks VALUES (?, ?, ?, ?, ?, ?)", (monitor.name, at, result.ok, result.status, result.ms, result.error))
            row = self.db.execute("SELECT up, since, failures FROM state WHERE monitor = ?", (monitor.name,)).fetchone()
            was_up, since, failures = (bool(row[0]), row[1], row[2]) if row else (True, at, 0)
            failures = 0 if result.ok else failures + 1
            now_up = result.ok if not was_up else failures < monitor.fail_after
            event = None
            if now_up != was_up:
                detail = "recovered" if now_up else result.error or "check failed"
                event = Event(monitor.name, monitor.url, now_up, at, detail, round(at - since) if now_up else 0)
                since = at
            self.db.execute("INSERT OR REPLACE INTO state VALUES (?, ?, ?, ?)", (monitor.name, now_up, since, failures))
        return event

    def is_up(self, name: str) -> bool | None:
        row = self.db.execute("SELECT up FROM state WHERE monitor = ?", (name,)).fetchone()
        return bool(row[0]) if row else None

    def uptime(self, name: str, since: float) -> float | None:
        """Share of checks that passed since `since`, as a percentage."""
        total, passed = self.db.execute("SELECT COUNT(*), SUM(ok) FROM checks WHERE monitor = ? AND at >= ?", (name, since)).fetchone()
        return round(100 * passed / total, 2) if total else None

    def latency(self, name: str, since: float) -> int | None:
        """Median response time of the passing checks, in milliseconds."""
        rows = self.db.execute("SELECT ms FROM checks WHERE monitor = ? AND at >= ? AND ok = 1 ORDER BY ms", (name, since)).fetchall()
        return rows[len(rows) // 2][0] if rows else None

    def last(self, name: str) -> tuple[float, Result] | None:
        row = self.db.execute("SELECT at, ok, status, ms, error FROM checks WHERE monitor = ? ORDER BY at DESC LIMIT 1", (name,)).fetchone()
        return (row[0], Result(bool(row[1]), row[2], row[3], row[4])) if row else None

    def daily(self, name: str, now: float, days: int) -> list[float | None]:
        """Uptime for each of the last `days` days, oldest first. None where there is no data."""
        start = now - days * DAY
        rows = self.db.execute(
            "SELECT CAST((at - ?) / ? AS INTEGER) AS day, COUNT(*), SUM(ok) FROM checks WHERE monitor = ? AND at >= ? AND at <= ? GROUP BY day",
            (start, DAY, name, start, now),
        ).fetchall()
        found = {min(day, days - 1): 100 * passed / total for day, total, passed in rows}
        return [found.get(day) for day in range(days)]

    def prune(self, before: float) -> int:
        with self.db:
            return self.db.execute("DELETE FROM checks WHERE at < ?", (before,)).rowcount


def check_all(config: Config, store: Store, probe: Probe, now: float, notify: Notify | None = None) -> list[Event]:
    """Probe every monitor at once, record the results, and report state changes."""
    with ThreadPoolExecutor(max_workers=min(16, len(config.monitors))) as pool:
        results = list(pool.map(probe, config.monitors))
    events = [event for monitor, result in zip(config.monitors, results) if (event := store.record(monitor, now, result))]
    store.prune(now - config.retention_days * DAY)
    for event in events:
        if notify:
            try:
                notify(event)
            except Exception as exc:  # an alert that cannot be sent must not stop the checks
                print(f"pulsewatch: alert failed: {exc}", file=sys.stderr)
    return events


def duration(seconds: int) -> str:
    if seconds < 60:
        return f"{seconds}s"
    minutes = seconds // 60
    if minutes < 60:
        return f"{minutes}m {seconds % 60}s"
    hours = minutes // 60
    if hours < 24:
        return f"{hours}h {minutes % 60}m"
    return f"{hours // 24}d {hours % 24}h"


def message(event: Event) -> str:
    if event.up:
        return f"RECOVERED: {event.monitor} is back up after {duration(event.down_seconds)}. {event.url}"
    return f"DOWN: {event.monitor} is failing: {event.detail}. {event.url}"


def webhook_notifier(url: str, timeout: float = 10.0) -> Notify:
    """Posts {"text": ...}, the shape Slack, Discord (/slack) and Mattermost accept."""

    def notify(event: Event) -> None:
        body = json.dumps({"text": message(event)}).encode()
        request = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json"})
        urllib.request.urlopen(request, timeout=timeout).close()

    return notify


def status_rows(config: Config, store: Store, now: float) -> list[dict]:
    rows = []
    for monitor in config.monitors:
        last = store.last(monitor.name)
        rows.append(
            {
                "name": monitor.name,
                "url": monitor.url,
                "up": store.is_up(monitor.name),
                "uptime_24h": store.uptime(monitor.name, now - DAY),
                "uptime_30d": store.uptime(monitor.name, now - 30 * DAY),
                "latency_ms": store.latency(monitor.name, now - DAY),
                "last_error": last[1].error if last and not last[1].ok else "",
            }
        )
    return rows


def _percent(value: float | None) -> str:
    return "-" if value is None else f"{value:.2f}%"


def to_table(rows: list[dict]) -> str:
    table = [("MONITOR", "STATE", "24H", "30D", "MEDIAN", "LAST ERROR")]
    for row in rows:
        state = "?" if row["up"] is None else "up" if row["up"] else "DOWN"
        latency = "-" if row["latency_ms"] is None else f"{row['latency_ms']}ms"
        table.append((row["name"], state, _percent(row["uptime_24h"]), _percent(row["uptime_30d"]), latency, row["last_error"]))
    widths = [max(len(line[i]) for line in table) for i in range(5)]
    return "\n".join("  ".join(cell.ljust(widths[i]) if i < 5 else cell for i, cell in enumerate(line)).rstrip() for line in table) + "\n"


_PAGE = """<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">{refresh}
<title>{title}</title>
<style>
body{{font:16px/1.5 system-ui,sans-serif;max-width:720px;margin:48px auto;padding:0 20px;color:#16181d;background:#fafafa}}
h1{{font-size:22px;margin:0 0 4px}} .banner{{padding:14px 18px;border-radius:8px;color:#fff;font-weight:600;margin:24px 0}}
.ok{{background:#1a7f4b}} .bad{{background:#c0392b}} .none{{background:#7a7f87}}
.card{{background:#fff;border:1px solid #e3e5e8;border-radius:8px;padding:16px 18px;margin:12px 0}}
.row{{display:flex;justify-content:space-between;gap:12px;align-items:baseline}} .muted{{color:#6a6f78;font-size:13px}}
.bars{{display:flex;gap:2px;margin-top:12px}} .bars i{{flex:1;height:28px;border-radius:2px}}
.state{{font-weight:600}} .state.ok,.state.bad,.state.none{{background:none}} .state.ok{{color:#1a7f4b}} .state.bad{{color:#c0392b}} .state.none{{color:#7a7f87}}
</style></head><body>
<h1>{title}</h1><div class="muted">Updated {updated} UTC</div>
<div class="banner {banner_class}">{banner}</div>
{cards}
</body></html>
"""


def _bar_colour(value: float | None) -> str:
    if value is None:
        return "#e3e5e8"
    return "#1a7f4b" if value >= 99.5 else "#d9a400" if value >= 95 else "#c0392b"


def render_page(config: Config, store: Store, now: float, title: str = "Status", days: int = 30, refresh: int = 0) -> str:
    """A self-contained HTML status page: no scripts, no external files."""
    rows = status_rows(config, store, now)
    down = [row["name"] for row in rows if row["up"] is False]
    if down:
        banner, banner_class = f"{len(down)} of {len(rows)} services are down", "bad"
    elif all(row["up"] is None for row in rows):
        banner, banner_class = "No checks have run yet", "none"
    else:
        banner, banner_class = "All services are up", "ok"
    cards = []
    for row in rows:
        state, css = ("No data", "none") if row["up"] is None else ("Up", "ok") if row["up"] else ("Down", "bad")
        bars = "".join(
            f'<i style="background:{_bar_colour(value)}" title="{"no data" if value is None else f"{value:.1f}%"}"></i>'
            for value in store.daily(row["name"], now, days)
        )
        cards.append(
            f'<div class="card"><div class="row"><strong>{html.escape(row["name"])}</strong>'
            f'<span class="state {css}">{state}</span></div>'
            f'<div class="bars">{bars}</div>'
            f'<div class="row muted"><span>{days} days ago</span><span>{_percent(row["uptime_30d"])} uptime</span><span>today</span></div></div>'
        )
    return _PAGE.format(
        title=html.escape(title),
        refresh=f'<meta http-equiv="refresh" content="{refresh}">' if refresh > 0 else "",
        updated=time.strftime("%Y-%m-%d %H:%M", time.gmtime(now)),
        banner=banner,
        banner_class=banner_class,
        cards="\n".join(cards),
    )


def main(argv: list[str] | None = None, probe: Probe = http_probe, clock: Callable[[], float] = time.time) -> int:
    parser = argparse.ArgumentParser(prog="pulsewatch", description="Uptime checks, alerts and a status page.")
    parser.add_argument("command", choices=("check", "run", "status", "page"))
    parser.add_argument("-c", "--config", default="pulsewatch.json", help="config file (default pulsewatch.json)")
    parser.add_argument("--db", default="pulsewatch.db", help="SQLite database (default pulsewatch.db)")
    parser.add_argument("-o", "--output", default="status.html", help="where `page` writes (default status.html)")
    parser.add_argument("--title", default="Status", help="heading of the status page")
    parser.add_argument("--refresh", type=int, default=0, metavar="SECONDS", help="make the status page reload itself this often")
    parser.add_argument("--json", action="store_true", help="`status` prints JSON")
    parser.add_argument("--only", metavar="NAME", help="work on this one monitor")
    parser.add_argument("--version", action="version", version=__version__)
    args = parser.parse_args(argv)

    try:
        config = load_config(json.loads(Path(args.config).read_text(encoding="utf-8")))
    except (OSError, json.JSONDecodeError, ConfigError) as exc:
        print(f"pulsewatch: {exc}", file=sys.stderr)
        return 2
    if args.only:
        chosen = tuple(m for m in config.monitors if m.name == args.only)
        if not chosen:
            print(f"pulsewatch: no monitor is named {args.only!r}", file=sys.stderr)
            return 2
        config = replace(config, monitors=chosen)
    store = Store(args.db)
    notify = webhook_notifier(config.webhook) if config.webhook else None

    if args.command == "check":
        for event in check_all(config, store, probe, clock(), notify):
            print(message(event))
        return 0 if all(store.is_up(m.name) for m in config.monitors) else 1
    if args.command == "run":
        try:
            while True:
                for event in check_all(config, store, probe, clock(), notify):
                    print(message(event), flush=True)
                time.sleep(config.interval)
        except KeyboardInterrupt:
            return 0
    if args.command == "status":
        rows = status_rows(config, store, clock())
        sys.stdout.write(json.dumps(rows, indent=2) + "\n" if args.json else to_table(rows))
        return 0
    Path(args.output).write_text(render_page(config, store, clock(), args.title, refresh=args.refresh), encoding="utf-8")
    print(f"wrote {args.output}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
