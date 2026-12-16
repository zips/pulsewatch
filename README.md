# pulsewatch

[![CI](https://github.com/zips/pulsewatch/actions/workflows/ci.yml/badge.svg)](https://github.com/zips/pulsewatch/actions/workflows/ci.yml)

Check that your sites are up, get a message when one goes down, and publish a status page.
One Python file, no dependencies, state in a single SQLite file. It runs on the smallest server you have.

```console
$ pulsewatch status
MONITOR   STATE  24H      30D     MEDIAN  LAST ERROR
Website   up     100.00%  99.58%  180ms
API       up     100.00%  98.19%  189ms
Checkout  DOWN   87.50%   99.31%  182ms   expected HTTP 200, got 503
```

## Install

```bash
pip install git+https://github.com/zips/pulsewatch
```

Python 3.10 or newer.

## Configure

`pulsewatch.json`:

```json
{
  "interval": 60,
  "webhook": "https://hooks.slack.com/services/...",
  "monitors": [
    { "name": "Website", "url": "https://example.com/" },
    { "name": "API", "url": "https://api.example.com/health", "contains": "ok", "timeout": 5 },
    { "name": "Checkout", "url": "https://example.com/checkout", "fail_after": 3 }
  ]
}
```

| Field | Default | Meaning |
| --- | --- | --- |
| `monitors[].url` | required | What to request |
| `monitors[].name` | the URL | Shown in alerts and on the status page |
| `monitors[].expect_status` | 200 | The HTTP status that counts as up |
| `monitors[].contains` | none | Text the response must include |
| `monitors[].timeout` | 10 | Seconds before a check gives up |
| `monitors[].fail_after` | 2 | Failed checks in a row before the monitor is down |
| `monitors[].max_ms` | no limit | A response slower than this many milliseconds fails the check |
| `monitors[].headers` | none | Extra request headers, for example an API key for a health endpoint |
| `interval` | 60 | Seconds between rounds in `run` |
| `webhook` | none | Where alerts are posted |
| `retention_days` | 90 | How long check history is kept |

A typo in the file stops with a message naming the field, for example `monitors[1]: unknown field 'retries'`.

## Use

```bash
pulsewatch check     # one round; exit 1 if anything is down. Made for cron.
pulsewatch check --only API   # check a single monitor
pulsewatch run       # keep checking every `interval` seconds
pulsewatch status    # the table above; add --json for machines
pulsewatch page -o /var/www/status.html --title "Acme status"
pulsewatch page --refresh 60   # the page reloads itself every minute
```

From cron, checking every minute and refreshing the page:

```cron
* * * * * cd /srv/pulsewatch && pulsewatch check; pulsewatch page -o /var/www/status.html
```

## Alerts

One message when a monitor goes down and one when it recovers, never one per failed check:

```
DOWN: Checkout is failing: expected HTTP 200, got 503. https://example.com/checkout
RECOVERED: Checkout is back up after 12m 4s. https://example.com/checkout
```

The webhook receives `{"text": "..."}`, the shape Slack and Mattermost incoming webhooks accept (Discord too, with `/slack` added to the webhook URL).
`fail_after` exists so a single dropped request does not wake anyone up. A webhook that cannot be reached is logged and never stops the checks.

## Status page

`pulsewatch page` writes one HTML file with no scripts and no external assets, so any web server or static host can serve it.
Each monitor gets a bar per day for the last 30 days: green at 99.5% or better, amber from 95%, red below, grey where there is no data.

## Design notes

- Monitors are checked in parallel, so one slow site does not delay the others.
- The network call and the clock are passed in as arguments. The tests script outages minute by minute without sleeping or opening a socket.
- Uptime is the share of checks that passed, not wall-clock time, which keeps the number honest when the checker itself was off.

## Limits

- It checks from one location, so it cannot tell a site outage from a network problem at the checker.
- HTTP(S) GET only: no TCP, ping or certificate-expiry checks.

## Develop

```bash
pip install -e ".[dev]"
pytest
```

MIT licensed.
