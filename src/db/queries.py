from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from src.db.models import open_connection


class Database:
    def __init__(self, db_path: str):
        self.conn = open_connection(db_path)
        self._supports_extended_discovered_via = self._detect_extended_discovered_via()

    def _detect_extended_discovered_via(self) -> bool:
        row = self.conn.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'tokens'"
        ).fetchone()
        ddl = str(row["sql"]) if row and row["sql"] else ""
        return "bankr_launches" in ddl and "flaunch_api" in ddl

    def close(self) -> None:
        self.conn.close()

    def token_exists(self, token_address: str, chain: str) -> bool:
        row = self.conn.execute(
            "SELECT 1 FROM tokens WHERE token_address = ? AND chain = ? LIMIT 1",
            (token_address, chain),
        ).fetchone()
        return row is not None

    def insert_token(self, token: dict[str, Any], discovered_via: str) -> int:
        via = discovered_via
        if not self._supports_extended_discovered_via and discovered_via in {"bankr_launches", "flaunch_api"}:
            via = "dex_listener"

        values = (
            token.get("token_address"),
            token.get("chain"),
            token.get("token_symbol"),
            token.get("token_name"),
            token.get("pair_address"),
            token.get("paired_with"),
            token.get("deployer_address"),
            via,
            token.get("liquidity"),
        )
        cur = self.conn.execute(
            """
            INSERT OR IGNORE INTO tokens (
                token_address, chain, symbol, name, pair_address,
                paired_with, deployer_address, discovered_via, initial_liquidity_usd
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            values,
        )
        self.conn.commit()
        return int(cur.lastrowid or 0)

    def get_source_cursor(self, source: str) -> str | None:
        row = self.conn.execute(
            "SELECT last_value FROM source_cursors WHERE source = ?",
            (source,),
        ).fetchone()
        if not row:
            return None
        return str(row["last_value"])

    def set_source_cursor(self, source: str, last_value: str) -> None:
        self.conn.execute(
            """
            INSERT INTO source_cursors (source, last_value)
            VALUES (?, ?)
            ON CONFLICT(source) DO UPDATE SET
                last_value = excluded.last_value,
                updated_at = CURRENT_TIMESTAMP
            """,
            (source, str(last_value)),
        )
        self.conn.commit()

    def get_credits_used_today(self) -> int:
        row = self.conn.execute(
            """
            SELECT COALESCE(SUM(credits_used), 0) AS c
            FROM credit_usage
            WHERE date(called_at) = date('now')
            """
        ).fetchone()
        return int(row["c"]) if row else 0

    def log_credit_usage(self, endpoint: str, credits_used: int, success: bool = True) -> None:
        self.conn.execute(
            "INSERT INTO credit_usage (endpoint, credits_used, success) VALUES (?, ?, ?)",
            (endpoint, int(credits_used), bool(success)),
        )
        self.conn.commit()

    def get_tokens(self, tier: str, limit: int, last_checked_before: datetime | None = None):
        if last_checked_before:
            return self.conn.execute(
                """
                SELECT * FROM tokens
                WHERE tier = ? AND (last_checked_at IS NULL OR last_checked_at < ?)
                ORDER BY COALESCE(last_checked_at, '1970-01-01') ASC
                LIMIT ?
                """,
                (tier, last_checked_before.isoformat(), limit),
            ).fetchall()
        return self.conn.execute(
            """
            SELECT * FROM tokens
            WHERE tier = ?
            ORDER BY discovered_at DESC
            LIMIT ?
            """,
            (tier, limit),
        ).fetchall()

    def update_last_checked(self, token_id: int) -> None:
        now = datetime.now(timezone.utc).isoformat()
        self.conn.execute(
            "UPDATE tokens SET last_checked_at = ?, check_count = check_count + 1 WHERE id = ?",
            (now, token_id),
        )
        self.conn.commit()

    def set_token_tier(self, token_id: int, tier: str) -> None:
        self.conn.execute("UPDATE tokens SET tier = ? WHERE id = ?", (tier, token_id))
        self.conn.commit()

    def update_token_metrics(self, token_id: int, metrics: dict[str, Any]) -> None:
        self.conn.execute(
            """
            UPDATE tokens
            SET
                current_price_usd = ?,
                volume_24h_usd = ?,
                holder_count = ?,
                market_cap_usd = ?,
                liquidity_usd = ?
            WHERE id = ?
            """,
            (
                metrics.get("price_usd"),
                metrics.get("volume_usd"),
                metrics.get("holder_count"),
                metrics.get("market_cap_usd"),
                metrics.get("liquidity_usd"),
                token_id,
            ),
        )
        self.conn.commit()

    def insert_volume_history(self, token_id: int, metrics: dict[str, Any]) -> None:
        self.conn.execute(
            """
            INSERT INTO volume_history (token_id, volume_usd, inflow_usd, outflow_usd, holder_count, price_usd)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                token_id,
                metrics.get("volume_usd"),
                metrics.get("inflow_usd"),
                metrics.get("outflow_usd"),
                metrics.get("holder_count"),
                metrics.get("price_usd"),
            ),
        )
        self.conn.commit()

    def get_volume_history(self, token_id: int, hours: int) -> list[Any]:
        return self.conn.execute(
            """
            SELECT * FROM volume_history
            WHERE token_id = ?
              AND checked_at >= datetime('now', ?)
            ORDER BY checked_at ASC
            """,
            (token_id, f"-{int(hours)} hours"),
        ).fetchall()

    def set_baseline(self, token_id: int, metrics: dict[str, Any]) -> None:
        now = datetime.now(timezone.utc).isoformat()
        self.conn.execute(
            """
            UPDATE tokens
            SET baseline_volume_24h = ?,
                baseline_holder_count = ?,
                baseline_set_at = ?
            WHERE id = ?
            """,
            (metrics.get("volume_usd"), metrics.get("holder_count"), now, token_id),
        )
        self.conn.commit()

    def insert_alert(self, token_id: int, alert_type: str, alert_data: str, summary: str) -> int:
        cur = self.conn.execute(
            """
            INSERT INTO alerts (token_id, alert_type, alert_data, summary, sent_to_telegram)
            VALUES (?, ?, json(?), ?, FALSE)
            """,
            (token_id, alert_type, alert_data, summary),
        )
        self.conn.execute(
            """
            UPDATE tokens
            SET alert_count = alert_count + 1,
                last_alert_at = datetime('now')
            WHERE id = ?
            """,
            (token_id,),
        )
        self.conn.commit()
        return int(cur.lastrowid or 0)

    def mark_alert_sent(self, alert_id: int) -> None:
        self.conn.execute("UPDATE alerts SET sent_to_telegram = TRUE WHERE id = ?", (alert_id,))
        self.conn.commit()

    def get_alert_count_last_24h(self, token_id: int) -> int:
        row = self.conn.execute(
            """
            SELECT COUNT(*) AS c
            FROM alerts
            WHERE token_id = ?
              AND triggered_at >= datetime('now', '-24 hours')
            """,
            (token_id,),
        ).fetchone()
        return int(row["c"]) if row else 0

    def in_cooldown(self, token_id: int, cooldown_minutes: int) -> bool:
        row = self.conn.execute(
            "SELECT last_alert_at FROM tokens WHERE id = ?",
            (token_id,),
        ).fetchone()
        if not row or not row["last_alert_at"]:
            return False
        res = self.conn.execute(
            """
            SELECT CASE
                     WHEN datetime(last_alert_at) >= datetime('now', ?)
                     THEN 1 ELSE 0
                   END AS in_cd
            FROM tokens
            WHERE id = ?
            """,
            (f"-{int(cooldown_minutes)} minutes", token_id),
        ).fetchone()
        return bool(res["in_cd"]) if res else False
