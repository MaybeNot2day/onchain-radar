from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass
class Anomaly:
    type: str
    data: dict[str, Any]


def detect_volume_spike(token, current_metrics: dict[str, Any], history: list, config: dict[str, Any]) -> Anomaly | None:
    if len(history) < 3:
        return None

    avg_volume = sum(float(h["volume_usd"] or 0.0) for h in history) / len(history)
    current_volume = float(current_metrics.get("volume_usd") or 0.0)
    liquidity = float(current_metrics.get("liquidity_usd") or 0.0)
    holders = int(current_metrics.get("holder_count") or 0)

    if avg_volume <= 0:
        return None

    multiplier = current_volume / avg_volume
    min_mult = float(config["anomalies"].get("volume_spike_multiplier", 3.0))
    min_delta = float(config["anomalies"].get("min_volume_delta_usd", 50000))
    min_liquidity = float(config["anomalies"].get("min_liquidity_for_alert_usd", 25000))
    min_holders = int(config["anomalies"].get("min_holders_for_alert", 50))

    if multiplier >= min_mult and (current_volume - avg_volume) >= min_delta and liquidity >= min_liquidity and holders >= min_holders:
        return Anomaly(
            type="volume_spike",
            data={
                "current_volume": current_volume,
                "avg_volume": avg_volume,
                "multiplier": round(multiplier, 2),
                "volume_delta_usd": current_volume - avg_volume,
            },
        )
    return None


def detect_holder_acceleration(current_metrics: dict[str, Any], history: list, config: dict[str, Any]) -> Anomaly | None:
    if len(history) < 2:
        return None

    oldest = int(history[0]["holder_count"] or 0)
    newest = int(current_metrics.get("holder_count") or 0)
    if oldest <= 0 or newest <= oldest:
        return None

    growth = (newest - oldest) / float(oldest)
    min_growth = float(config["anomalies"].get("holder_growth_pct_24h", 100)) / 100.0
    min_holders = int(config["anomalies"].get("min_holders_for_alert", 50))
    if growth >= min_growth and newest >= min_holders:
        return Anomaly(
            type="holder_acceleration",
            data={
                "previous_holders": oldest,
                "current_holders": newest,
                "growth_pct": round(growth * 100, 2),
            },
        )
    return None
