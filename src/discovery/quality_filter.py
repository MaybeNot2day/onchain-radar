from __future__ import annotations

from typing import Any


class QualityFilter:
    def __init__(self, config: dict[str, Any]):
        self.config = config

    def passes(self, token: dict[str, Any]) -> tuple[bool, str]:
        min_liq = float(self.config.get("filters", {}).get("min_liquidity_usd", 5000))
        reject_deployers = set(self.config.get("filters", {}).get("reject_deployers", []))
        deployer = token.get("deployer_address")
        if deployer and deployer in reject_deployers:
            return False, "rejected_deployer"

        liquidity = token.get("liquidity") or token.get("liquidity_usd")
        if liquidity is not None:
            try:
                if float(liquidity) < min_liq:
                    return False, "liquidity_below_threshold"
            except (TypeError, ValueError):
                return False, "invalid_liquidity"

        return True, "ok"
