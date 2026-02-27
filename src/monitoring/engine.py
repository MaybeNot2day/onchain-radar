from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta, timezone
from typing import Any

from src.alerting.summarizer import generate_alert_summary
from src.alerting.telegram_bot import send_telegram_message
from src.db.queries import Database
from src.monitoring.anomaly import Anomaly, detect_holder_acceleration, detect_volume_spike
from src.monitoring.nansen_client import NansenClient
from src.utils.logging import get_logger


def _first_data(payload: dict[str, Any]) -> dict[str, Any]:
    data = payload.get("data", [])
    if isinstance(data, dict):
        return data
    if isinstance(data, list) and data:
        return data[0]
    return {}


def fetch_token_metrics(client: NansenClient, token) -> dict[str, Any]:
    chain = token["chain"]
    token_address = token["token_address"]

    info = client.post(
        "tgm/token-information",
        {
            "chain": chain,
            "token_address": token_address,
            "timeframe": "1d",
        },
    )
    row = _first_data(info)
    if not row:
        fallback = client.post(
            "token-screener",
            {
                "chains": [chain],
                "timeframe": "24h",
                "pagination": {"page": 1, "per_page": 1},
                "filters": {"token_address": token_address},
            },
        )
        row = _first_data(fallback)

    token_details = row.get("token_details") or {}
    spot = row.get("spot_metrics") or {}

    return {
        "price_usd": row.get("price_usd"),
        "volume_usd": row.get("volume") or row.get("volume_24h_usd") or spot.get("volume_total_usd"),
        "holder_count": row.get("holders_count") or row.get("holder_count") or spot.get("total_holders"),
        "market_cap_usd": (
            row.get("fdv")
            or row.get("fdv_usd")
            or row.get("fully_diluted_valuation")
            or row.get("fullyDilutedValuationUsd")
            or token_details.get("fdv")
            or token_details.get("fdv_usd")
            or token_details.get("fully_diluted_valuation")
            or row.get("market_cap_usd")
            or token_details.get("market_cap_usd")
        ),
        "liquidity_usd": row.get("liquidity") or spot.get("liquidity_usd"),
        "inflow_usd": row.get("buy_volume") or row.get("inflow_usd") or spot.get("buy_volume_usd"),
        "outflow_usd": row.get("sell_volume") or row.get("outflow_usd") or spot.get("sell_volume_usd"),
    }


def fetch_smart_money_activity(client: NansenClient, token) -> dict[str, Any]:
    body = client.post(
        "smart-money/dex-trades",
        {
            "chains": [token["chain"]],
            "smFilter": ["180D Smart Trader", "Fund", "Smart Trader", "30D Smart Trader"],
            "pagination": {"page": 1, "recordsPerPage": 50},
        },
    )
    trades = body.get("data", [])
    token_addr = token["token_address"].lower()

    relevant = [
        t
        for t in trades
        if str(t.get("tokenBoughtAddress", "")).lower() == token_addr
        or str(t.get("tokenSoldAddress", "")).lower() == token_addr
    ]
    buys = [t for t in relevant if str(t.get("tokenBoughtAddress", "")).lower() == token_addr]
    sells = [t for t in relevant if str(t.get("tokenSoldAddress", "")).lower() == token_addr]
    total_buy_usd = sum(float(t.get("valueInUsd") or 0.0) for t in buys)
    unique_buyers = len({str(t.get("address")) for t in buys if t.get("address")})

    return {
        "has_smart_money": len(buys) > 0,
        "buy_count": len(buys),
        "sell_count": len(sells),
        "total_buy_usd": total_buy_usd,
        "unique_buyers": unique_buyers,
    }


def _token_age_hours(token) -> float:
    raw = token["discovered_at"]
    if not raw:
        return 9999.0
    try:
        ts = datetime.fromisoformat(str(raw).replace("Z", "+00:00"))
    except ValueError:
        return 9999.0
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    return (datetime.now(timezone.utc) - ts).total_seconds() / 3600.0


def _to_float(value: Any) -> float:
    try:
        return float(value or 0.0)
    except (TypeError, ValueError):
        return 0.0


def _to_int(value: Any) -> int:
    try:
        return int(value or 0)
    except (TypeError, ValueError):
        return 0


def _monitor_target_fdv(config: dict[str, Any]) -> float:
    return float(config.get("monitoring", {}).get("monitor_fdv_target_usd", 400000))


def _monitor_band_pct(config: dict[str, Any]) -> float:
    return float(config.get("monitoring", {}).get("monitor_fdv_band_pct", 0.5))


def _min_monitor_liquidity(config: dict[str, Any]) -> float:
    return float(
        config.get("monitoring", {}).get(
            "min_monitor_liquidity_usd",
            config.get("discovery", {}).get("min_discovery_liquidity_usd", 50000),
        )
    )


def _in_monitor_band(fdv: float, config: dict[str, Any]) -> bool:
    if fdv <= 0:
        return False
    target = _monitor_target_fdv(config)
    band = _monitor_band_pct(config)
    min_fdv = target * (1.0 - band)
    max_fdv = target * (1.0 + band)
    return min_fdv <= fdv <= max_fdv


def _eligible_by_stored_metrics(token, config: dict[str, Any]) -> bool:
    fdv = _to_float(token["market_cap_usd"])
    liq = _to_float(token["liquidity_usd"])
    return _in_monitor_band(fdv, config) and liq >= _min_monitor_liquidity(config)


def _priority_key(token, config: dict[str, Any]):
    target = _monitor_target_fdv(config)
    fdv = _to_float(token["market_cap_usd"])
    liq = _to_float(token["liquidity_usd"])
    vol = _to_float(token["volume_24h_usd"])
    if fdv <= 0:
        return (9999.0, -liq, -vol)
    rel_dist = abs(fdv - target) / max(target, 1.0)
    return (rel_dist, -liq, -vol)


def _select_tokens_for_cycle(hot_pool: list[Any], warm_pool: list[Any], config: dict[str, Any]) -> list[Any]:
    max_hot = int(config["monitoring"].get("max_hot_tokens", 20))
    max_warm = int(config["monitoring"].get("max_warm_tokens", 20))
    bootstrap_hot = int(config["monitoring"].get("unknown_metrics_bootstrap_hot", 5))

    hot_known = sorted([t for t in hot_pool if _eligible_by_stored_metrics(t, config)], key=lambda t: _priority_key(t, config))
    warm_known = sorted([t for t in warm_pool if _eligible_by_stored_metrics(t, config)], key=lambda t: _priority_key(t, config))

    selected_hot = hot_known[:max_hot]
    selected_ids = {int(t["id"]) for t in selected_hot}

    if len(selected_hot) < max_hot:
        hot_new = [
            t
            for t in hot_pool
            if int(t["id"]) not in selected_ids and int(t["check_count"] or 0) == 0
        ]
        hot_new = sorted(hot_new, key=lambda t: str(t["discovered_at"]), reverse=True)
        selected_hot.extend(hot_new[: min(max_hot - len(selected_hot), bootstrap_hot)])
        selected_ids = {int(t["id"]) for t in selected_hot}

    selected_warm = [t for t in warm_known if int(t["id"]) not in selected_ids][:max_warm]
    return selected_hot + selected_warm


def _compute_confidence(anomalies: list[dict[str, Any]], metrics: dict[str, Any], config: dict[str, Any]) -> dict[str, Any]:
    score = 0
    reasons: list[str] = []
    by_type = {a["type"]: a.get("data", {}) for a in anomalies}

    if "volume_spike" in by_type:
        score += 2
        reasons.append("volume")
    if "holder_acceleration" in by_type:
        score += 1
        reasons.append("holders")
    if "smart_money" in by_type:
        score += 2
        reasons.append("smart_money")

    liquidity = _to_float(metrics.get("liquidity_usd"))
    strong_liquidity = max(
        float(config.get("anomalies", {}).get("min_liquidity_for_alert_usd", 25000)) * 2.0,
        float(config.get("alerts", {}).get("high_liquidity_usd", 50000)),
    )
    if liquidity >= strong_liquidity:
        score += 1
        reasons.append("liquidity")

    if score >= 5:
        label = "High"
    elif score >= 3:
        label = "Medium"
    else:
        label = "Low"

    return {
        "score": score,
        "max_score": 6,
        "label": label,
        "reasons": reasons,
    }


def _build_parameters_block(token, anomalies: list[dict[str, Any]], metrics: dict[str, Any], confidence: dict[str, Any]) -> str:
    vol = _to_float(metrics.get("volume_usd"))
    liq = _to_float(metrics.get("liquidity_usd"))
    mcap = _to_float(metrics.get("market_cap_usd"))
    holders = _to_int(metrics.get("holder_count"))

    by_type = {a["type"]: a.get("data", {}) for a in anomalies}
    signal_bits: list[str] = []
    if "volume_spike" in by_type:
        signal_bits.append(f"vol x{by_type['volume_spike'].get('multiplier', '?')}")
    if "holder_acceleration" in by_type:
        signal_bits.append(f"holders +{by_type['holder_acceleration'].get('growth_pct', '?')}%")
    if "smart_money" in by_type:
        sm = by_type["smart_money"]
        signal_bits.append(f"SM buys {sm.get('buy_count', 0)} / sells {sm.get('sell_count', 0)}")

    symbol = token["symbol"] or token["token_address"][:8]
    signals = ", ".join(signal_bits) if signal_bits else "none"
    return (
        f"*Parameters*\n"
        f"Token: `{symbol}` ({token['chain']})\n"
        f"Confidence: *{confidence['label']}* ({confidence['score']}/{confidence['max_score']})\n"
        f"Signals: {signals}\n"
        f"FDV: `${mcap:,.0f}` | Liq: `${liq:,.0f}` | Vol24h: `${vol:,.0f}` | Holders: `{holders}`"
    )


def _build_telegram_message(token, summary: str, anomalies: list[dict[str, Any]], metrics: dict[str, Any], confidence: dict[str, Any]) -> str:
    chain = token["chain"]
    if chain == "solana":
        dex_link = f"https://dexscreener.com/solana/{token['token_address']}"
    else:
        dex_link = f"https://dexscreener.com/base/{token['token_address']}"
    nansen_link = f"https://app.nansen.ai/token/{token['token_address']}?chain={chain}"
    params = _build_parameters_block(token, anomalies, metrics, confidence)
    return f"🔔 *On-Chain Radar Alert*\n\n{summary}\n\n{params}\n\n🔗 [DexScreener]({dex_link}) | [Nansen]({nansen_link})"


def run_monitoring_cycle(config: dict[str, Any], db: Database) -> dict[str, int]:
    log = get_logger("monitor_engine")
    api_key = config["env"].get("NANSEN_API_KEY", "")
    if not api_key:
        raise ValueError("NANSEN_API_KEY is missing")
    client = NansenClient(api_key=api_key, db=db)

    now = datetime.now(timezone.utc)
    warm_cutoff = now - timedelta(hours=12)
    oversample = max(1, int(config["monitoring"].get("selection_oversample_factor", 5)))
    hot_tokens = db.get_tokens(tier="hot", limit=int(config["monitoring"]["max_hot_tokens"]) * oversample)
    warm_tokens = db.get_tokens(
        tier="warm",
        limit=int(config["monitoring"]["max_warm_tokens"]) * oversample,
        last_checked_before=warm_cutoff,
    )
    tokens_to_check = _select_tokens_for_cycle(hot_tokens, warm_tokens, config)

    daily_budget = int(config["credits"]["daily_budget_soft_limit"])
    daily_used = db.get_credits_used_today()
    if daily_used >= int(daily_budget * 0.9):
        log.warning("monitor_skipped_budget", used=daily_used, budget=daily_budget)
        return {"checked": 0, "alerts": 0}

    projected = len(tokens_to_check) + (len(tokens_to_check) * 5 // 20)
    if daily_used + projected > daily_budget:
        max_tokens = max(1, (daily_budget - daily_used) // 2)
        tokens_to_check = tokens_to_check[:max_tokens]
        log.info("monitor_trimmed", max_tokens=max_tokens)

    alerts_sent = 0
    for token in tokens_to_check:
        token_id = int(token["id"])
        try:
            metrics = fetch_token_metrics(client, token)

            # Skip junk/unindexed tokens that have neither FDV nor liquidity data.
            fdv = _to_float(metrics.get("market_cap_usd"))
            liquidity = _to_float(metrics.get("liquidity_usd"))

            db.update_token_metrics(token_id, metrics)
            db.update_last_checked(token_id)

            if fdv <= 0 and liquidity <= 0:
                # Archive immediately to avoid repeatedly burning credits on clearly unusable tokens.
                db.set_token_tier(token_id, "archived")
                continue

            # Keep monitor focused on target momentum band.
            if not _in_monitor_band(fdv, config) or liquidity < _min_monitor_liquidity(config):
                db.set_token_tier(token_id, "archived")
                continue

            db.insert_volume_history(token_id, metrics)

            if token["baseline_volume_24h"] is None:
                db.set_baseline(token_id, metrics)
                continue

            if _token_age_hours(token) > 24 * int(config["monitoring"].get("warm_tier_max_age_days", 7)):
                continue

            history_48h = db.get_volume_history(token_id, hours=48)
            history_24h = db.get_volume_history(token_id, hours=24)
            anomalies: list[Anomaly] = []
            a1 = detect_volume_spike(token, metrics, history_48h, config)
            if a1:
                anomalies.append(a1)
            a2 = detect_holder_acceleration(metrics, history_24h, config)
            if a2:
                anomalies.append(a2)

            if not anomalies:
                continue

            max_per_day = int(config["alerts"].get("max_alerts_per_token_per_day", 3))
            cooldown_minutes = int(config["alerts"].get("cooldown_minutes", 60))
            if db.get_alert_count_last_24h(token_id) >= max_per_day:
                continue
            if db.in_cooldown(token_id, cooldown_minutes):
                continue

            if any(a.type == "volume_spike" for a in anomalies):
                sm = fetch_smart_money_activity(client, token)
                if sm.get("has_smart_money"):
                    anomalies.append(Anomaly(type="smart_money", data=sm))

            anomaly_payload = [{"type": a.type, "data": a.data} for a in anomalies]
            confidence = _compute_confidence(anomaly_payload, metrics, config)

            # Hard send guards to avoid obvious junk/honeypot-style alerts.
            min_liquidity = float(config.get("anomalies", {}).get("min_liquidity_for_alert_usd", 25000))
            liquidity = _to_float(metrics.get("liquidity_usd"))
            fdv = _to_float(metrics.get("market_cap_usd"))
            require_positive_fdv = bool(config.get("alerts", {}).get("require_positive_fdv", True))
            require_volume_or_sm = bool(config.get("alerts", {}).get("require_volume_or_smart_money", True))
            min_confidence = int(config.get("alerts", {}).get("min_confidence_score_for_send", 3))

            has_volume = any(a["type"] == "volume_spike" for a in anomaly_payload)
            has_sm = any(a["type"] == "smart_money" for a in anomaly_payload)

            if liquidity < min_liquidity:
                continue
            if require_positive_fdv and fdv <= 0:
                continue
            if require_volume_or_sm and not (has_volume or has_sm):
                continue
            if confidence["score"] < min_confidence:
                continue

            summary = generate_alert_summary(config, token, anomaly_payload)
            alert_data = {"anomalies": anomaly_payload, "confidence": confidence, "metrics": metrics}
            alert_id = db.insert_alert(token_id, "multi_signal", json.dumps(alert_data), summary)

            bot_token = config["env"].get("TELEGRAM_BOT_TOKEN", "")
            chat_id = config["env"].get("TELEGRAM_CHAT_ID", "")
            if bot_token and chat_id and config.get("telegram", {}).get("enabled", True):
                msg = _build_telegram_message(token, summary, anomaly_payload, metrics, confidence)
                asyncio.run(send_telegram_message(bot_token, chat_id, msg))
                db.mark_alert_sent(alert_id)
                alerts_sent += 1
        except Exception as exc:
            log.error("monitor_token_error", token=token["token_address"], error=str(exc))
            continue

    return {"checked": len(tokens_to_check), "alerts": alerts_sent}
