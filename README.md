# TradeOSS

Open-core tools for a local-first trading desk: read-only market data, paper simulation, journal analytics, and a weekly scorecard. Standard-library Python, no broker connection, no telemetry.

## Why now

U.S. equities move to 23/5 trading on December 6, 2026. NYSE Arca and Nasdaq will run an overnight session from 9:00 p.m. to 4:00 a.m. ET, with a one-hour maintenance pause from 8:00 p.m. to 9:00 p.m. ET. That means more hours to act, thinner books overnight, and less time for a manual process. A workflow that runs at any hour and leaves a record becomes basic infrastructure.

TradeOSS is that infrastructure, extracted from a working private desk and published as a reusable core.

## What is in the box

| Tool | What it does |
|---|---|
| `tools/market_snapshot.py` | Read-only public market snapshot for one run. GET only, host allowlist, refuses order, account, wallet, position, private and trade paths in code. |
| `tools/market_watch.py` | Streamed public market data for the live session. Watches only. Bare RFC 6455 websocket client, reconnect with backoff. |
| `tools/journal_stats.py` | Journal statistics from `journal/trades.jsonl`: expectancy, win rate, R distribution, review flags. JSON on stdout. |
| `tools/scorecard.py` | Self-contained weekly HTML scorecard with sample-size warnings and a fixed 30-case minimum before any verdict. |
| `tools/paper_sim.py` | Paper fills for a prep run's tickets. No orders, no keys, no network. |
| `tools/consistency.py` | Consistency score across K prep runs made from one frozen snapshot. Read only. |
| `tools/tradingview_reader.py` | Passive, read-only reader for a running TradingView Desktop over CDP. Scrubs tokens, cookies, user ids and session ids before output. |

About 7,300 lines of Python. Python 3.9 or newer.

## Safety model

- Read-only public data. The snapshot tool refuses URL paths that contain `order`, `account`, `wallet`, `position`, `private` or `trade/`.
- No order placement. The paper simulator sends nothing and holds no key.
- No credentials. No auth headers. The TradingView reader strips secret keys before anything leaves the process.
- No telemetry.
- Paper first. Live capital stays off until the desk has a record that justifies it.

Not financial advice.

## Quick start

```bash
python3 --version
python3 tools/journal_stats.py --selftest
python3 tools/scorecard.py --selftest
python3 tools/consistency.py --selftest
python3 tools/paper_sim.py --selftest
python3 tools/tradingview_reader.py --selftest
```

Each tool prints its own usage with `--help`, for example:

```bash
python3 tools/market_snapshot.py --help
python3 tools/scorecard.py --help
```

## Workspace shape

The tools expect a desk workspace, not a single file:

```
runs/<YYYY-MM-DD>-<mode>/     one folder per run, written by the desk
journal/trades.jsonl          one JSON object per closed trade
journal/<date>.md             daily debrief notes
```

`market_snapshot.py` writes `00-snapshot.json` into the run folder. `paper_sim.py` reads the run tickets and writes paper fills. `journal_stats.py` reads the journal. `scorecard.py` reads both and writes one HTML page.

## Status and roadmap

v0.1, extracted from a private desk in November 2026.

- v0.2: pip-installable package, pytest coverage, CI on macOS, Linux and Windows.
- v0.3: broker-agnostic read-only adapters and a plugin API for data sources.
- v1.0: documented workspace template, sample data, contributor guide and a stable run schema.

## What is not included

- The private method layer: the trader's own rules, checklists and skills.
- Order execution and broker credentials.
- Personal journals, runs and account data.

## Contributing

Open an issue with the use case, keep one change per pull request, and paste the relevant `--selftest` output in the description.

## License

MIT, see [LICENSE](LICENSE).
