# On-Chain Radar

Lean Python pipeline for small-cap token discovery and anomaly alerting on Base and Solana.

## Current Status

Project scaffold and core v1 pipeline pieces are in place:

- Config loader
- Structured logging
- SQLite schema + migrations bootstrap
- Nansen API client wrapper with credit tracking via response headers
- CLI entrypoint commands
- Monitoring engine with anomaly detection, budget guardrails, cooldown, and alert persistence
- Setup and smoke-test scripts

## Quick Start

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
cp .env.example .env
python scripts/setup_db.py
python scripts/test_nansen.py
```

## CLI

```bash
python -m src.main discover
python -m src.main monitor
python -m src.main maintain
python -m src.main credit-report
python -m src.main listen
```

## One-Command Session Run

Run the full pipeline for a fixed duration (listener + periodic monitor/discover + final credit report):

```bash
python3 scripts/run_session.py --hours 5
```

Logs are written to:

- `logs/session.log`
- `logs/listen.log`

## Notes

- Database file defaults to `data/radar.db`
- Logs go to `logs/`
- Fill `.env` values before API calls
