from __future__ import annotations

import argparse
import asyncio

from src.alerting.telegram_bot import send_telegram_message
from src.db.models import init_db
from src.db.queries import Database
from src.discovery.dex_listener import DexListener
from src.discovery.launch_sources import discover_via_bankr, discover_via_flaunch
from src.discovery.nansen_scanner import discover_via_nansen
from src.monitoring.engine import run_monitoring_cycle
from src.utils.config import load_config
from src.utils.logging import configure_logging, get_logger


def cmd_discover(config: dict) -> int:
    db = Database(config["paths"]["db"])
    try:
        inserted_nansen = discover_via_nansen(config, db)
        inserted_bankr = []
        inserted_flaunch = []
        if config.get("discovery", {}).get("bankr_enabled", True):
            inserted_bankr = discover_via_bankr(config, db)
        if config.get("discovery", {}).get("flaunch_enabled", True):
            inserted_flaunch = discover_via_flaunch(config, db)
    finally:
        db.close()
    log = get_logger("discover")
    log.info(
        "discover_complete",
        inserted_total=len(inserted_nansen) + len(inserted_bankr) + len(inserted_flaunch),
        nansen=len(inserted_nansen),
        bankr=len(inserted_bankr),
        flaunch=len(inserted_flaunch),
    )
    return 0


def cmd_monitor(config: dict) -> int:
    log = get_logger("monitor")
    db = Database(config["paths"]["db"])
    try:
        result = run_monitoring_cycle(config, db)
    finally:
        db.close()
    log.info("monitor_complete", tokens_checked=result["checked"], alerts_sent=result["alerts"])
    return 0


def cmd_maintain(config: dict) -> int:
    log = get_logger("maintain")
    db = Database(config["paths"]["db"])
    try:
        db.conn.execute(
            """
            UPDATE tokens
            SET tier = 'warm'
            WHERE tier = 'hot' AND discovered_at < datetime('now', '-48 hours')
            """
        )
        db.conn.execute(
            """
            UPDATE tokens
            SET tier = 'archived'
            WHERE tier = 'warm' AND discovered_at < datetime('now', '-7 days')
            AND (last_alert_at IS NULL OR last_alert_at < datetime('now', '-3 days'))
            """
        )
        db.conn.commit()
    finally:
        db.close()
    log.info("maintain_complete")
    return 0


def cmd_credit_report(config: dict) -> int:
    db = Database(config["paths"]["db"])
    try:
        used = db.get_credits_used_today()
    finally:
        db.close()
    limit = int(config["credits"]["daily_budget_soft_limit"])
    msg = f"Credit usage today: {used}/{limit}"
    log = get_logger("credits")
    log.info("credit_report", used=used, limit=limit)

    token = config["env"].get("TELEGRAM_BOT_TOKEN", "")
    chat_id = config["env"].get("TELEGRAM_CHAT_ID", "")
    if token and chat_id and config.get("telegram", {}).get("enabled", True):
        asyncio.run(send_telegram_message(token, chat_id, msg))
    return 0


def cmd_listen(config: dict) -> int:
    db = Database(config["paths"]["db"])
    try:
        listener = DexListener(config, db)
        asyncio.run(listener.run_forever())
    finally:
        db.close()
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="On-Chain Radar CLI")
    parser.add_argument("command", choices=["discover", "monitor", "maintain", "credit-report", "listen", "init-db"])
    parser.add_argument("--config", default=None)
    parser.add_argument("--log-level", default="INFO")
    return parser


def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    configure_logging(args.log_level)
    config = load_config(args.config)

    if args.command == "init-db":
        init_db(config["paths"]["db"])
        return 0
    if args.command == "discover":
        return cmd_discover(config)
    if args.command == "monitor":
        return cmd_monitor(config)
    if args.command == "maintain":
        return cmd_maintain(config)
    if args.command == "credit-report":
        return cmd_credit_report(config)
    if args.command == "listen":
        return cmd_listen(config)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
