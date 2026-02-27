from __future__ import annotations

from typing import Any

from src.db.queries import Database
from src.discovery.quality_filter import QualityFilter
from src.monitoring.nansen_client import NansenClient


def _num(token: dict[str, Any], *keys: str) -> float:
    for key in keys:
        val = token.get(key)
        if val is None:
            continue
        try:
            return float(val)
        except (TypeError, ValueError):
            continue
    return 0.0


def _passes_momentum_band(token: dict[str, Any], config: dict[str, Any]) -> bool:
    dcfg = config.get("discovery", {})
    target_mcap = float(dcfg.get("target_market_cap_usd", 400000))
    band_pct = float(dcfg.get("market_cap_band_pct", 0.5))
    min_liq = float(dcfg.get("min_discovery_liquidity_usd", 50000))
    min_vol = float(dcfg.get("min_discovery_volume_24h_usd", 100000))

    mcap = _num(
        token,
        "fdv",
        "fdv_usd",
        "fully_diluted_valuation",
        "fullyDilutedValuationUsd",
        "market_cap_usd",
        "marketCapUsd",
        "marketCap",
    )
    liq = _num(token, "liquidity", "liquidity_usd", "liquidityUsd")
    vol = _num(token, "buy_volume", "volume_24h_usd", "volumeUsd24h", "volume")

    if mcap <= 0 or liq <= 0:
        return False

    min_mcap = target_mcap * (1.0 - band_pct)
    max_mcap = target_mcap * (1.0 + band_pct)
    if mcap < min_mcap or mcap > max_mcap:
        return False
    if liq < min_liq:
        return False
    if vol < min_vol:
        return False
    return True


def discover_via_nansen(config: dict[str, Any], db: Database) -> list[dict[str, Any]]:
    api_key = config["env"].get("NANSEN_API_KEY", "")
    if not api_key:
        raise ValueError("NANSEN_API_KEY is missing")

    client = NansenClient(api_key=api_key, db=db)
    payload = {
        "chains": config.get("chains", ["solana", "base"]),
        "timeframe": "24h",
        "pagination": {"page": 1, "per_page": int(config["discovery"].get("nansen_page_size", 200))},
        "filters": {
            "trader_type": "sm" if config["discovery"].get("nansen_only_smart_money", True) else "all",
            "token_age_days": {"min": 0, "max": config["discovery"].get("nansen_max_token_age_days", 7)},
        },
        "order_by": [{"field": "buy_volume", "direction": "DESC"}],
    }
    body = client.post("token-screener", payload)
    tokens = body.get("data", [])
    quality_filter = QualityFilter(config)

    inserted: list[dict[str, Any]] = []
    max_candidates = int(config["discovery"].get("nansen_max_candidates_per_scan", 40))
    for token in tokens:
        token_address = token.get("token_address")
        chain = token.get("chain")
        if not token_address or not chain:
            continue
        if db.token_exists(token_address, chain):
            continue
        if not _passes_momentum_band(token, config):
            continue
        passed, _ = quality_filter.passes(token)
        if not passed:
            continue
        new_id = db.insert_token(token, discovered_via="nansen_screener")
        if new_id > 0:
            inserted.append(token)
        if len(inserted) >= max_candidates:
            break

    return inserted
