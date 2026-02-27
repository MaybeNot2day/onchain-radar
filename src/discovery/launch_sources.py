from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import requests

from src.db.queries import Database
from src.discovery.quality_filter import QualityFilter
from src.utils.logging import get_logger


HTTP_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
    "Accept": "application/json,text/plain,*/*",
}


def _now_unix() -> int:
    return int(datetime.now(timezone.utc).timestamp())


def _bootstrap_cursor_seconds(config: dict[str, Any]) -> int:
    hours = int(config.get("discovery", {}).get("launch_api_bootstrap_lookback_hours", 24))
    return _now_unix() - (hours * 3600)


def discover_via_bankr(config: dict[str, Any], db: Database) -> list[dict[str, Any]]:
    log = get_logger("discover_bankr")
    quality_filter = QualityFilter(config)
    cursor_key = "bankr_timestamp_ms"
    cursor_raw = db.get_source_cursor(cursor_key)
    if cursor_raw is None:
        cursor_ms = _bootstrap_cursor_seconds(config) * 1000
    else:
        cursor_ms = int(cursor_raw)

    try:
        resp = requests.get("https://api.bankr.bot/token-launches", headers=HTTP_HEADERS, timeout=30)
        resp.raise_for_status()
        launches = resp.json().get("launches", [])
    except Exception as exc:
        log.warning("bankr_fetch_failed", error=str(exc))
        return []

    launches_sorted = sorted(launches, key=lambda x: int(x.get("timestamp") or 0))
    inserted: list[dict[str, Any]] = []
    max_seen = cursor_ms

    for launch in launches_sorted:
        ts = int(launch.get("timestamp") or 0)
        if ts <= cursor_ms:
            continue
        token_address = launch.get("tokenAddress")
        chain = launch.get("chain")
        if not token_address or chain != "base":
            continue
        payload = {
            "token_address": token_address,
            "chain": "base",
            "pair_address": launch.get("poolId"),
            "paired_with": None,
            "deployer_address": (launch.get("deployer") or {}).get("walletAddress"),
            "liquidity": None,
            "token_symbol": launch.get("tokenSymbol"),
            "token_name": launch.get("tokenName"),
        }
        if db.token_exists(token_address, "base"):
            max_seen = max(max_seen, ts)
            continue
        passed, _ = quality_filter.passes(payload)
        if not passed:
            max_seen = max(max_seen, ts)
            continue
        new_id = db.insert_token(payload, discovered_via="bankr_launches")
        if new_id > 0:
            inserted.append(payload)
        max_seen = max(max_seen, ts)

    db.set_source_cursor(cursor_key, str(max_seen))
    return inserted


def discover_via_flaunch(config: dict[str, Any], db: Database) -> list[dict[str, Any]]:
    log = get_logger("discover_flaunch")
    quality_filter = QualityFilter(config)
    cursor_key = "flaunch_order_id"
    cursor_raw = db.get_source_cursor(cursor_key)
    if cursor_raw is None:
        cursor = _bootstrap_cursor_seconds(config)
    else:
        cursor = int(cursor_raw)

    params = {
        "limit": int(config.get("discovery", {}).get("flaunch_limit", 1000)),
        "orderId": cursor,
    }
    try:
        resp = requests.get("https://data.flayerlabs.xyz/tokens", params=params, headers=HTTP_HEADERS, timeout=30)
        resp.raise_for_status()
        body = resp.json()
        rows = body.get("result", [])
    except Exception as exc:
        log.warning("flaunch_fetch_failed", error=str(exc))
        return []

    inserted: list[dict[str, Any]] = []
    max_seen = cursor

    for row in rows:
        if int(row.get("chainId") or 0) != 8453:
            continue
        order_id = int(row.get("orderId") or 0)
        token_address = row.get("address")
        if not token_address:
            continue
        payload = {
            "token_address": token_address,
            "chain": "base",
            "pair_address": None,
            "paired_with": None,
            "deployer_address": row.get("creator"),
            "liquidity": None,
            "token_symbol": None,
            "token_name": None,
        }
        if db.token_exists(token_address, "base"):
            max_seen = max(max_seen, order_id)
            continue
        passed, _ = quality_filter.passes(payload)
        if not passed:
            max_seen = max(max_seen, order_id)
            continue
        new_id = db.insert_token(payload, discovered_via="flaunch_api")
        if new_id > 0:
            inserted.append(payload)
        max_seen = max(max_seen, order_id)

    db.set_source_cursor(cursor_key, str(max_seen))
    return inserted
