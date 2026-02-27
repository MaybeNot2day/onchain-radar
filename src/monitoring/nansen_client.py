from __future__ import annotations

from typing import Any

import requests

from src.db.queries import Database

NANSEN_API_BASE = "https://api.nansen.ai/api/v1"


class NansenClient:
    def __init__(self, api_key: str, db: Database, timeout: int = 30):
        self.api_key = api_key
        self.db = db
        self.timeout = timeout

    def post(self, endpoint: str, payload: dict[str, Any]) -> dict[str, Any]:
        url = f"{NANSEN_API_BASE}/{endpoint.lstrip('/')}"
        response = requests.post(
            url,
            headers={"apiKey": self.api_key, "Content-Type": "application/json"},
            json=payload,
            timeout=self.timeout,
        )
        credits_used = int(response.headers.get("X-Nansen-Credits-Used", 0) or 0)
        self.db.log_credit_usage(endpoint=endpoint, credits_used=credits_used, success=response.ok)
        response.raise_for_status()
        return response.json()
