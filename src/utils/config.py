from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import yaml
from dotenv import load_dotenv


def project_root() -> Path:
    return Path(__file__).resolve().parents[2]


def load_config(config_path: str | None = None) -> dict[str, Any]:
    root = project_root()
    load_dotenv(root / ".env", override=False)
    load_dotenv(root / ".env.local", override=True)
    path = Path(config_path) if config_path else project_root() / "config.yaml"

    with path.open("r", encoding="utf-8") as fh:
        config = yaml.safe_load(fh) or {}

    config.setdefault("paths", {})
    config["paths"].setdefault("db", str(project_root() / "data" / "radar.db"))
    config["paths"].setdefault("logs", str(project_root() / "logs"))

    config.setdefault("env", {})
    config["env"]["NANSEN_API_KEY"] = os.getenv("NANSEN_API_KEY", "")
    config["env"]["TELEGRAM_BOT_TOKEN"] = os.getenv("TELEGRAM_BOT_TOKEN", "")
    config["env"]["TELEGRAM_CHAT_ID"] = os.getenv("TELEGRAM_CHAT_ID", "")
    config["env"]["ANTHROPIC_API_KEY"] = os.getenv("ANTHROPIC_API_KEY", "")

    config.setdefault("discovery", {})
    if os.getenv("SOLANA_RPC_WS"):
        config["discovery"]["solana_rpc_ws"] = os.getenv("SOLANA_RPC_WS")
    if os.getenv("SOLANA_RPC_HTTP"):
        config["discovery"]["solana_rpc_http"] = os.getenv("SOLANA_RPC_HTTP")
    if os.getenv("BASE_RPC_WS"):
        config["discovery"]["base_rpc_ws"] = os.getenv("BASE_RPC_WS")
    if os.getenv("BASE_RPC_HTTP"):
        config["discovery"]["base_rpc_http"] = os.getenv("BASE_RPC_HTTP")

    return config
