from __future__ import annotations

import asyncio
from collections import Counter
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import requests
import websockets
from web3 import Web3

from src.db.queries import Database
from src.discovery.quality_filter import QualityFilter
from src.utils.logging import get_logger

RAYDIUM_V4_PROGRAM = "675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8"
UNISWAP_V3_FACTORY_BASE = "0x33128a8fC17869897dcE68Ed026d694621f6FDfD"
POOL_CREATED_TOPIC = Web3.keccak(text="PoolCreated(address,address,uint24,int24,address)").hex()
WSOL_MINT = "So11111111111111111111111111111111111111112"


@dataclass
class TokenCandidate:
    token_address: str
    chain: str
    pair_address: str | None = None
    paired_with: str | None = None
    deployer_address: str | None = None
    initial_liquidity_usd: float | None = None
    token_symbol: str | None = None
    token_name: str | None = None


class DexListener:
    def __init__(self, config: dict[str, Any], db: Database):
        self.config = config
        self.db = db
        self.log = get_logger("dex_listener")
        self.quality_filter = QualityFilter(config)
        self._solana_http = self.config.get("discovery", {}).get("solana_rpc_http", "https://api.mainnet-beta.solana.com")
        self._stats = Counter()
        self._reject_reasons = Counter()

    async def run_forever(self) -> None:
        tasks = [
            asyncio.create_task(self._run_solana_loop()),
            asyncio.create_task(self._run_base_loop()),
            asyncio.create_task(self._stats_loop()),
        ]
        await asyncio.gather(*tasks)

    async def _stats_loop(self) -> None:
        while True:
            await asyncio.sleep(60)
            self.log.info(
                "listener_stats",
                sol_raw=self._stats.get("sol_raw", 0),
                sol_candidates=self._stats.get("sol_candidates", 0),
                base_raw=self._stats.get("base_raw", 0),
                base_candidates=self._stats.get("base_candidates", 0),
                inserted=self._stats.get("inserted", 0),
                duplicates=self._stats.get("duplicates", 0),
                rejected=self._stats.get("rejected", 0),
                rejects=dict(self._reject_reasons),
            )
            self._stats = Counter()
            self._reject_reasons = Counter()

    async def _run_solana_loop(self) -> None:
        ws_url = self.config.get("discovery", {}).get("solana_rpc_ws")
        if not ws_url:
            self.log.error("solana_listener_disabled", reason="missing_rpc_url")
            return
        backoff = 1
        while True:
            try:
                await self._listen_solana(ws_url)
                backoff = 1
            except Exception as exc:
                self.log.error("solana_listener_error", error=str(exc), retry_in_sec=backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 60)

    async def _listen_solana(self, ws_url: str) -> None:
        async with websockets.connect(ws_url, ping_interval=20, ping_timeout=20) as ws:
            sub = {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "logsSubscribe",
                "params": [
                    {"mentions": [RAYDIUM_V4_PROGRAM]},
                    {"commitment": "confirmed"},
                ],
            }
            await ws.send(json.dumps(sub))
            self.log.info("solana_listener_started", endpoint=ws_url)
            async for raw in ws:
                self._stats["sol_raw"] += 1
                msg = json.loads(raw)
                candidate = self._parse_solana_log(msg)
                if candidate:
                    self._stats["sol_candidates"] += 1
                    self._persist_candidate(candidate, source="dex_listener")

    def _parse_solana_log(self, msg: dict[str, Any]) -> TokenCandidate | None:
        params = msg.get("params", {})
        result = params.get("result", {})
        value = result.get("value", {})
        logs = value.get("logs", [])
        if not any("initialize2" in str(line).lower() for line in logs):
            return None
        signature = value.get("signature")
        if not signature:
            return None

        tx_data = self._fetch_solana_transaction(signature)
        token_mint = self._extract_solana_token_mint(tx_data)
        deployer = self._extract_solana_deployer(tx_data)
        if not token_mint:
            token_mint = f"sol_sig_{signature}"

        return TokenCandidate(
            token_address=token_mint,
            chain="solana",
            pair_address=None,
            paired_with=WSOL_MINT,
            deployer_address=deployer,
            initial_liquidity_usd=None,
        )

    def _fetch_solana_transaction(self, signature: str) -> dict[str, Any]:
        payload = {
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getTransaction",
            "params": [
                signature,
                {
                    "encoding": "jsonParsed",
                    "commitment": "confirmed",
                    "maxSupportedTransactionVersion": 0,
                },
            ],
        }
        resp = requests.post(self._solana_http, json=payload, timeout=15)
        resp.raise_for_status()
        body = resp.json()
        return body.get("result") or {}

    @staticmethod
    def _extract_solana_token_mint(tx_data: dict[str, Any]) -> str | None:
        meta = tx_data.get("meta") or {}
        post = meta.get("postTokenBalances") or []
        mints = [entry.get("mint") for entry in post if entry.get("mint")]
        non_wsol = [m for m in mints if m != WSOL_MINT]
        if non_wsol:
            return str(non_wsol[0])
        if mints:
            return str(mints[0])
        return None

    @staticmethod
    def _extract_solana_deployer(tx_data: dict[str, Any]) -> str | None:
        tx = tx_data.get("transaction") or {}
        message = tx.get("message") or {}
        keys = message.get("accountKeys") or []
        for key in keys:
            if isinstance(key, dict) and key.get("signer") and key.get("pubkey"):
                return str(key["pubkey"])
            if isinstance(key, str):
                return key
        return None

    async def _run_base_loop(self) -> None:
        ws_url = self.config.get("discovery", {}).get("base_rpc_ws")
        if not ws_url or "YOUR_KEY" in ws_url:
            self.log.warning("base_listener_disabled", reason="missing_or_placeholder_rpc_url")
            return
        backoff = 1
        while True:
            try:
                await self._listen_base(ws_url)
                backoff = 1
            except Exception as exc:
                self.log.error("base_listener_error", error=str(exc), retry_in_sec=backoff)
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 60)

    async def _listen_base(self, ws_url: str) -> None:
        factories = self.config.get("discovery", {}).get("base_factory_addresses") or [UNISWAP_V3_FACTORY_BASE]
        checksummed = [Web3.to_checksum_address(addr) for addr in factories]

        async with websockets.connect(ws_url, ping_interval=20, ping_timeout=20) as ws:
            sub = {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "eth_subscribe",
                "params": [
                    "logs",
                    {
                        "address": checksummed,
                        "topics": [POOL_CREATED_TOPIC],
                    },
                ],
            }
            await ws.send(json.dumps(sub))
            self.log.info("base_listener_started", endpoint=ws_url, factories=len(checksummed))
            async for raw in ws:
                self._stats["base_raw"] += 1
                msg = json.loads(raw)
                result = (msg.get("params") or {}).get("result")
                if not result:
                    continue
                candidate = self._parse_base_log(result)
                if candidate:
                    self._stats["base_candidates"] += 1
                    self._persist_candidate(candidate, source="dex_listener")

    def _parse_base_log(self, entry: Any) -> TokenCandidate | None:
        topics = entry.get("topics") or []
        data = entry.get("data") or ""
        if len(topics) < 3:
            return None

        token0 = self._topic_to_address(topics[1])
        token1 = self._topic_to_address(topics[2])
        pool = self._decode_pool_from_data(data)
        tx_hash = entry.get("transactionHash")
        deployer = tx_hash if isinstance(tx_hash, str) else None

        if not token0 or not token1:
            return None

        token_address = token0
        paired_with = token1

        base_pairs = {
            str(a).lower() for a in (self.config.get("filters", {}).get("allowed_pairs", {}) or {}).get("base", [])
        }
        token0_l = token0.lower()
        token1_l = token1.lower()
        if token0_l in base_pairs and token1_l not in base_pairs:
            token_address = token1
            paired_with = token0
        elif token1_l in base_pairs and token0_l not in base_pairs:
            token_address = token0
            paired_with = token1

        return TokenCandidate(
            token_address=token_address,
            chain="base",
            pair_address=pool or entry.get("address"),
            paired_with=paired_with,
            deployer_address=deployer,
            initial_liquidity_usd=None,
        )

    @staticmethod
    def _topic_to_address(topic_hex: str) -> str | None:
        if not topic_hex or not isinstance(topic_hex, str):
            return None
        if not topic_hex.startswith("0x") or len(topic_hex) < 42:
            return None
        return Web3.to_checksum_address("0x" + topic_hex[-40:])

    @staticmethod
    def _decode_pool_from_data(data_hex: str) -> str | None:
        if not data_hex or not isinstance(data_hex, str) or not data_hex.startswith("0x"):
            return None
        body = data_hex[2:]
        if len(body) < 128:
            return None
        word2 = body[64:128]
        if len(word2) != 64:
            return None
        return Web3.to_checksum_address("0x" + word2[-40:])

    def _persist_candidate(self, candidate: TokenCandidate, source: str) -> None:
        if self.db.token_exists(candidate.token_address, candidate.chain):
            self._stats["duplicates"] += 1
            return
        payload = {
            "token_address": candidate.token_address,
            "chain": candidate.chain,
            "pair_address": candidate.pair_address,
            "paired_with": candidate.paired_with,
            "deployer_address": candidate.deployer_address,
            "liquidity": candidate.initial_liquidity_usd,
            "token_symbol": candidate.token_symbol,
            "token_name": candidate.token_name,
            "discovered_at": datetime.now(timezone.utc).isoformat(),
        }
        passed, reason = self.quality_filter.passes(payload)
        if not passed:
            self._stats["rejected"] += 1
            self._reject_reasons[reason] += 1
            self.log.info("listener_candidate_rejected", chain=candidate.chain, reason=reason)
            return
        self.db.insert_token(payload, discovered_via=source)
        self._stats["inserted"] += 1
        self.log.info("listener_candidate_inserted", chain=candidate.chain, token=candidate.token_address)
