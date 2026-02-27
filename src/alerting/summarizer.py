from __future__ import annotations

import json
from typing import Any

import anthropic


def _fallback_summary(token, anomalies: list[dict[str, Any]]) -> str:
    parts = [f"*{token['symbol'] or token['token_address']}* on *{token['chain']}*"]
    for anomaly in anomalies:
        if anomaly["type"] == "volume_spike":
            m = anomaly["data"].get("multiplier")
            parts.append(f"Volume spike: {m}x vs rolling avg")
        elif anomaly["type"] == "holder_acceleration":
            g = anomaly["data"].get("growth_pct")
            parts.append(f"Holder growth: +{g}%")
        elif anomaly["type"] == "smart_money":
            b = anomaly["data"].get("buy_count")
            parts.append(f"Smart money buys: {b}")
    parts.append("Risk: early-stage token, verify liquidity and sellability")
    return "\n".join(parts)


def generate_alert_summary(config: dict[str, Any], token, anomalies: list[dict[str, Any]]) -> str:
    api_key = config["env"].get("ANTHROPIC_API_KEY", "")
    if not api_key:
        return _fallback_summary(token, anomalies)

    model = config.get("alerts", {}).get("claude_model", "claude-sonnet-4-20250514")
    client = anthropic.Anthropic(api_key=api_key)
    context = {
        "token": {
            "symbol": token["symbol"],
            "chain": token["chain"],
            "token_address": token["token_address"],
            "market_cap_usd": token["market_cap_usd"],
            "liquidity_usd": token["liquidity_usd"],
            "holder_count": token["holder_count"],
        },
        "anomalies": anomalies,
    }
    response = client.messages.create(
        model=model,
        max_tokens=220,
        system=(
            "You produce concise token alert summaries for Telegram. Max 5 lines. "
            "Include: trigger, key metrics, and one explicit risk note. No advice."
        ),
        messages=[
            {
                "role": "user",
                "content": f"Generate a Telegram markdown alert:\n{json.dumps(context)}",
            }
        ],
    )
    return response.content[0].text
