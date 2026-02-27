# On-Chain Radar: Small Cap Discovery & Anomaly Alerting Pipeline

## Implementation Specification v1.2

**Author:** DS + Claude  
**Date:** 2026-02-26  
**Status:** Specification — momentum-first pivot (sub-7d, ~$400k mcap band)

---

## 1. Project Overview

### What This Is

A lightweight Python pipeline that discovers early-momentum small-cap tokens on Base and Solana (age < 7 days, target mcap band centered around ~$400k), adds them to a local watchlist, monitors them for anomalous on-chain activity (volume spikes, Smart Money engagement, holder growth), and sends actionable alert summaries to Telegram.

### What This Is NOT

- Not a trading bot — no execution, no wallet integration
- Not an agent framework — no LLM loops, no autonomous decision-making
- Not real-time sniping — we target "early confirmation" (hours), not milliseconds
- Not a dashboard — output is Telegram alerts only

### Core Design Principles

- **Credit-efficient**: All architecture decisions optimize for Nansen API credit budget (11,000 credits/month)
- **Lean**: No frameworks, no agent scaffolding. Python + cron + SQLite + Telegram bot
- **Deterministic first, LLM second**: Discovery and alerting use programmatic filters. Claude API is only used for final alert summarization
- **Fail-safe**: If any component fails, the others continue. No cascading failures

---

## 2. Architecture

```
┌─────────────────────────────────────────────────────────┐
│                     DISCOVERY LAYER                      │
│                    (runs every 1 hour)                    │
│                                                          │
│  ┌──────────────────┐    ┌─────────────────────────┐    │
│  │  DEX Pool Listener│    │  Nansen Token Screener  │    │
│  │  (Base + Solana)  │    │  (Base + Solana)        │    │
│  │  FREE - RPC calls │    │  1 credit/call          │    │
│  └────────┬─────────┘    └───────────┬─────────────┘    │
│           │                          │                   │
│           └──────────┬───────────────┘                   │
│                      ▼                                   │
│            ┌──────────────────┐                          │
│            │  QUALITY FILTER  │                          │
│            │  (rug detection, │                          │
│            │   min liquidity, │                          │
│            │   holder checks) │                          │
│            └────────┬─────────┘                          │
│                     ▼                                    │
│            ┌──────────────────┐                          │
│            │  SQLite WATCHLIST│                          │
│            │  (token_address, │                          │
│            │   chain, added,  │                          │
│            │   tier, metrics) │                          │
│            └────────┬─────────┘                          │
└─────────────────────┼───────────────────────────────────┘
                      │
┌─────────────────────┼───────────────────────────────────┐
│                MONITORING LAYER                          │
│              (runs every 2 hours)                        │
│                     ▼                                    │
│  ┌──────────────────────────────────────────┐           │
│  │         TIERED MONITORING                 │           │
│  │                                           │           │
│  │  HOT (< 48h old, max 15 tokens)          │           │
│  │  → Check every 2h                         │           │
│  │  → Nansen TGM flows (1 credit each)      │           │
│  │                                           │           │
│  │  WARM (48h-7d old, max 30 tokens)         │           │
│  │  → Check every 12h                        │           │
│  │  → Nansen TGM flows (1 credit each)      │           │
│  │                                           │           │
│  │  EXPIRED (> 7d, no alerts triggered)      │           │
│  │  → Archive, stop monitoring               │           │
│  └──────────────────┬───────────────────────┘           │
│                     ▼                                    │
│  ┌──────────────────────────────────────────┐           │
│  │         ANOMALY DETECTION                 │           │
│  │                                           │           │
│  │  1. Volume spike > 3x rolling avg         │           │
│  │  2. Smart Money wallet(s) bought          │           │
│  │     (5 credits — ONLY if #1 triggers)     │           │
│  │  3. Holder count acceleration             │           │
│  │  4. Large non-deployer liquidity add      │           │
│  └──────────────────┬───────────────────────┘           │
└─────────────────────┼───────────────────────────────────┘
                      │
┌─────────────────────┼───────────────────────────────────┐
│                ALERT LAYER                               │
│                     ▼                                    │
│  ┌──────────────────────────────────────────┐           │
│  │  Claude API (1 call per alert)            │           │
│  │  → Summarize structured data              │           │
│  │  → Produce actionable 5-line brief        │           │
│  └──────────────────┬───────────────────────┘           │
│                     ▼                                    │
│  ┌──────────────────────────────────────────┐           │
│  │  Telegram Bot                             │           │
│  │  → Send alert to your chat                │           │
│  │  → Include DexScreener link               │           │
│  └──────────────────────────────────────────┘           │
└─────────────────────────────────────────────────────────┘
```

**v1.2 operating mode:** treat Nansen Token Screener as the primary intake and launch/listener feeds as secondary enrichment. Discovery prioritizes tokens with: age <= 7 days, market cap near target band (center ~$400k), liquidity floor, and minimum 24h volume.

---

## 3. Credit Budget Model

### Available Credits

| Source | Credits | Cost |
|--------|---------|------|
| Nansen Pro monthly starter | 1,000 | Included in $49/mo sub |
| Purchased credits (10k for $10) | 10,000 | $10/mo |
| **Total** | **11,000** | **$59/mo** |

### Credit Cost Per Endpoint

Source: [Nansen API Credit Pricing](https://docs.nansen.ai/about/credits-and-pricing-guide)

**IMPORTANT NOTE:** Nansen documentation has changed over time and endpoint pages may not stay perfectly synchronized with old screenshots/guides. Current endpoint docs show `tgm/token-screener` at 1 credit. **Before building, make a test call and read `X-Nansen-Credits-Used` + `X-Nansen-Credits-Remaining` response headers to confirm real billing in your account.**

| Endpoint | Credit Cost | Used For |
|----------|-------------|----------|
| `POST /v1/token-screener` | 1 or 5 (verify!) | Discovery scan |
| `POST /v1/tgm/flows` | 1 | Volume/flow monitoring |
| `POST /v1/tgm/who-bought-sold` | 1 | Buyer breakdown |
| `POST /v1/tgm/holders` | 5 | Holder distribution |
| `POST /v1/smart-money/dex-trades` | 5 | Smart Money trade lookup |
| `POST /v1/smart-money/inflows` | 5 | Smart Money net flows |
| `POST /v1/smart-money/netflows` | 5 | Smart Money accumulation |
| `POST /v1/profiler/address/current-balance` | 1 | Wallet balance check |
| All Label endpoints | 500 | DO NOT USE — too expensive |

### Monthly Budget Allocation (Conservative Estimate)

| Component | Calculation | Credits/month |
|-----------|-------------|---------------|
| Discovery: Token Screener | 1 credit × 24/day × 30 days | 720 |
| Monitoring HOT: TGM flows | 1 credit × 20 tokens × 12 checks/day × 30 days | 7,200 |
| Monitoring WARM: TGM flows | 1 credit × 20 tokens × 2 checks/day × 30 days | 1,200 |
| Smart Money deep dive (on anomaly only) | 5 credits × ~5 tokens/day × 30 days | 750 |
| Holder checks (on anomaly only) | 5 credits × ~3 tokens/day × 30 days | 450 |
| Buffer for retries/errors | — | 1,000 |
| **Total** | | **~11,320** |

This is slightly above the 11,000 target if anomaly frequency is high. In practice, apply adaptive throttling (trim HOT set, skip non-critical deep dives) when burn-rate exceeds target.

### Cost Scenarios (v1.1)

Use scenario planning, not only a single-point estimate:

| Scenario | Assumptions | Estimated credits/month |
|----------|-------------|-------------------------|
| Best case | token-screener=1, HOT=15, WARM=15, low anomaly rate | ~8,200 |
| Base case | token-screener=1, HOT=20, WARM=20, moderate anomaly rate | ~10,500 |
| Conservative high case | token-screener=1, HOT=25, WARM=25, higher anomaly rate | ~12,400 (over budget) |
| Stress case | high anomaly bursts + retries + uncapped watchlist drift | ~14,000+ (over budget) |

**Actionable rule:** if rolling 3-day average burn implies >10,500 credits/month, automatically tighten caps and disable non-critical deep-dive endpoints until usage returns to target.

---

## 4. Component Specifications

### 4.1 DEX Pool Listener (Free — No Nansen Credits)

**Purpose:** Detect new token pairs on Base and Solana DEXs within minutes of creation.

**Solana (Raydium + Pump.fun):**

- **Method:** WebSocket connection to Solana RPC node, listening to Raydium AMM V4 program (`675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8`) for `initialize2` instruction in logs
- **Also monitor:** Raydium CPMM pools, Pump.fun program for new token mints
- **RPC Provider:** Use a free-tier Solana RPC (Helius free, QuickNode free, or public RPC). For production reliability, Helius Developer plan ($49/mo) is recommended but not required to start
- **Implementation:** Use `solana-py` or `websockets` library. Listen via `logsSubscribe` or `onProgramAccountChange`
- **Output:** For each new pool: token_address, paired_token (SOL/USDC), initial_liquidity_amount, deployer_address, pool_address, timestamp

**Base (Uniswap V3 / Aerodrome):**

- **Method:** Subscribe to `PairCreated` / `PoolCreated` events on Uniswap V3 Factory (`0x33128a8fC17869897dcE68Ed026d694621f6FDfD`) and Aerodrome Factory contracts on Base
- **RPC Provider:** Base public RPC, Alchemy free tier, or Infura free tier
- **Implementation:** Use `web3.py` with websocket provider. Filter for factory contract events
- **Output:** Same fields as Solana output

**Key Implementation Notes:**
- The WebSocket listener should run as a persistent background process (not cron)
- Implement reconnection logic with exponential backoff — WebSocket connections WILL drop
- Deduplicate by token_address before inserting into watchlist
- Log all raw events to a file for debugging

```python
# Pseudocode — Solana new pool listener
import asyncio
from solana.rpc.websocket_api import connect

RAYDIUM_V4 = "675kPX9MHTjS2zt1qfr1NYHuzeLXfQM9H24wFSUt1Mp8"

async def listen_raydium():
    async with connect("wss://api.mainnet-beta.solana.com") as ws:
        await ws.logs_subscribe(
            {"mentions": [RAYDIUM_V4]},
            commitment="confirmed"
        )
        async for msg in ws:
            logs = msg.result.value.logs
            if any("initialize2" in log for log in logs):
                signature = msg.result.value.signature
                # Fetch full transaction to extract token details
                # Apply quality filters
                # Insert into watchlist DB
```

```python
# Pseudocode — Base new pool listener
from web3 import Web3

UNISWAP_V3_FACTORY = "0x33128a8fC17869897dcE68Ed026d694621f6FDfD"
POOL_CREATED_TOPIC = Web3.keccak(text="PoolCreated(address,address,uint24,int24,address)")

def listen_base_pools(w3):
    event_filter = w3.eth.filter({
        "address": UNISWAP_V3_FACTORY,
        "topics": [POOL_CREATED_TOPIC.hex()]
    })
    while True:
        for event in event_filter.get_new_entries():
            # Decode event data
            # Extract token addresses, fee tier
            # Apply quality filters
            # Insert into watchlist DB
        time.sleep(2)  # Poll interval
```

### 4.2 Quality Filter

**Purpose:** Reject obvious rugs, honeypots, and junk tokens before they hit the watchlist.

**Filters (applied at discovery time):**

| Filter | Threshold | Rationale |
|--------|-----------|-----------|
| Minimum initial liquidity | $5,000 USD | Below this, too easy to manipulate |
| Paired with known token | SOL, USDC, WETH, USDbC | Exotic pairs are usually scams |
| Token is not a known scam pattern | Renounced mint (Solana), non-honeypot (Base) | Basic rug check |
| Not a redeployment | Check if same deployer created & rugged before | Repeat offender detection |

**For Base (EVM):**
- Check if contract is verified on BaseScan (optional, many legit tokens launch unverified)
- Check if there's a sell tax > 10% using a simulated swap (use DEX Screener API — free)

**For Solana:**
- Check if mint authority is revoked (if not, deployer can mint infinite tokens)
- Check if freeze authority is revoked
- Use Helius DAS API or direct RPC to check token metadata

**Implementation:** Create a `QualityFilter` class with a `passes(token_data) -> bool` method. Log rejection reasons.

### 4.3 SQLite Watchlist Database

**Schema:**

```sql
CREATE TABLE tokens (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    token_address TEXT NOT NULL,
    chain TEXT NOT NULL CHECK(chain IN ('solana', 'base')),
    symbol TEXT,
    name TEXT,
    pair_address TEXT,
    paired_with TEXT,  -- SOL, WETH, USDC, etc.
    deployer_address TEXT,
    
    -- Discovery metadata
    discovered_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    discovered_via TEXT NOT NULL CHECK(discovered_via IN ('dex_listener', 'nansen_screener', 'bankr_launches', 'flaunch_api')),
    initial_liquidity_usd REAL,
    
    -- Monitoring state
    tier TEXT NOT NULL DEFAULT 'hot' CHECK(tier IN ('hot', 'warm', 'archived')),
    last_checked_at TIMESTAMP,
    check_count INTEGER DEFAULT 0,
    
    -- Latest metrics (updated on each check)
    current_price_usd REAL,
    volume_24h_usd REAL,
    holder_count INTEGER,
    market_cap_usd REAL,
    liquidity_usd REAL,
    
    -- Baseline metrics (set on first successful check)
    baseline_volume_24h REAL,
    baseline_holder_count INTEGER,
    baseline_set_at TIMESTAMP,
    
    -- Alert tracking
    alert_count INTEGER DEFAULT 0,
    last_alert_at TIMESTAMP,
    
    UNIQUE(token_address, chain)
);

CREATE TABLE volume_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    token_id INTEGER NOT NULL REFERENCES tokens(id),
    checked_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    volume_usd REAL,
    inflow_usd REAL,
    outflow_usd REAL,
    holder_count INTEGER,
    price_usd REAL
);

CREATE TABLE alerts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    token_id INTEGER NOT NULL REFERENCES tokens(id),
    triggered_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    alert_type TEXT NOT NULL,  -- 'volume_spike', 'smart_money', 'holder_acceleration', 'liquidity_add'
    alert_data JSON,           -- structured data about the anomaly
    summary TEXT,              -- Claude-generated summary
    sent_to_telegram BOOLEAN DEFAULT FALSE
);

CREATE TABLE credit_usage (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    endpoint TEXT NOT NULL,
    credits_used INTEGER NOT NULL,
    called_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    success BOOLEAN
);

-- Indexes for common queries
CREATE INDEX idx_tokens_tier ON tokens(tier);
CREATE INDEX idx_tokens_chain ON tokens(chain);
CREATE INDEX idx_tokens_discovered ON tokens(discovered_at);
CREATE INDEX idx_volume_history_token ON volume_history(token_id, checked_at);
```

**Tier Management Logic:**

```python
def update_tiers(db):
    now = datetime.utcnow()
    
    # HOT → WARM after 48 hours
    db.execute("""
        UPDATE tokens SET tier = 'warm' 
        WHERE tier = 'hot' 
        AND discovered_at < ?
    """, (now - timedelta(hours=48),))
    
    # WARM → ARCHIVED after 7 days with no alerts
    db.execute("""
        UPDATE tokens SET tier = 'archived'
        WHERE tier = 'warm'
        AND discovered_at < ?
        AND (last_alert_at IS NULL OR last_alert_at < ?)
    """, (now - timedelta(days=7), now - timedelta(days=3)))
```

### 4.4 Nansen Discovery Scanner (Primary Intake)

**Purpose:** Primary intake for higher-quality candidates. Focus on early-momentum tokens, not just fresh launches.

**Schedule:** Every 1 hour via cron

**Implementation:**

```python
import requests
from datetime import datetime, timedelta

NANSEN_API_BASE = "https://api.nansen.ai/api/v1"

def discover_via_nansen(api_key: str, db) -> list:
    """
    Scan for sub-7d momentum candidates on Base + Solana.
    Cost: 1 credit/call expected (verify actual cost in headers).
    """
    now = datetime.utcnow()
    yesterday = now - timedelta(hours=24)
    
    response = requests.post(
        f"{NANSEN_API_BASE}/token-screener",
        headers={
            "apiKey": api_key,
            "Content-Type": "application/json"
        },
        json={
            "chains": ["solana", "base"],
            "timeframe": "24h",
            "pagination": {"page": 1, "per_page": 200},
            "filters": {
                "trader_type": "all",
                "token_age_days": {"min": 0, "max": 7}
            },
            "order_by": [{"field": "buy_volume", "direction": "DESC"}]
        }
    )
    
    credits_used = int(response.headers.get("X-Nansen-Credits-Used", 0))
    log_credit_usage(db, "token-screener", credits_used)
    
    tokens = response.json().get("data", [])
    new_tokens = []
    
    for token in tokens:
        # Check if already in watchlist
        if not db.token_exists(token["token_address"], token["chain"]):
            # Apply momentum-band + quality filters
            if momentum_filter.passes(token) and quality_filter.passes(token):
                db.insert_token(token, discovered_via="nansen_screener")
                new_tokens.append(token)
    
    return new_tokens
```

### 4.5 Monitoring Engine

**Purpose:** Periodically check watchlisted tokens for anomalous activity.

**Schedule:** Every 2 hours via cron (but only checks tokens whose tier warrants it)

**Logic:**

```python
def run_monitoring_cycle(db, nansen_api_key: str):
    now = datetime.utcnow()
    
    # Get tokens due for checking
    max_hot = config.monitoring.max_hot_tokens
    max_warm = config.monitoring.max_warm_tokens

    hot_tokens = db.get_tokens(
        tier="hot",
        order_by="discovered_at DESC",
        limit=max_hot
    )
    warm_tokens = db.get_tokens(
        tier="warm",
        last_checked_before=now - timedelta(hours=12),
        order_by="last_checked_at ASC",
        limit=max_warm
    )
    
    tokens_to_check = hot_tokens + warm_tokens
    
    # Budget guard: skip if remaining daily budget is too low
    daily_credits_used = db.get_credits_used_today()
    daily_budget = 11000 / 30  # ~366 credits/day
    if daily_credits_used > daily_budget * 0.9:
        log.warning("Approaching daily credit budget, skipping cycle")
        return

    # Preflight projected spend for this cycle (flows checks + expected anomalies)
    projected_flow_credits = len(tokens_to_check) * 1
    projected_anomaly_credits = int(len(tokens_to_check) * 0.15) * 5
    projected_cycle = projected_flow_credits + projected_anomaly_credits
    if daily_credits_used + projected_cycle > daily_budget:
        log.warning("Projected cycle exceeds daily budget, trimming token set")
        tokens_to_check = tokens_to_check[: max(1, int((daily_budget - daily_credits_used) // 2))]
    
    for token in tokens_to_check:
        try:
            metrics = fetch_token_metrics(token, nansen_api_key, db)
            db.update_token_metrics(token.id, metrics)
            db.insert_volume_history(token.id, metrics)
            
            # Set baseline on first check
            if token.baseline_volume_24h is None:
                db.set_baseline(token.id, metrics)
                continue
            
            # Run anomaly checks
            anomalies = detect_anomalies(token, metrics, db)
            
            if anomalies:
                # Only now spend credits on Smart Money lookup
                if any(a.type == "volume_spike" for a in anomalies):
                    sm_data = fetch_smart_money_activity(
                        token, nansen_api_key, db
                    )
                    if sm_data.has_smart_money:
                        anomalies.append(Anomaly(
                            type="smart_money",
                            data=sm_data
                        ))
                
                # Generate and send alert
                send_alert(token, anomalies, db)
                
        except NansenAPIError as e:
            log.error(f"Nansen API error for {token.symbol}: {e}")
            continue
        except Exception as e:
            log.error(f"Unexpected error for {token.symbol}: {e}")
            continue
```

### 4.6 Anomaly Detection

**v1.2 Alert Confirmation Rule:** prefer momentum confirmation over spike-only triggers.

- Volume anomaly must pass both relative and absolute thresholds
- Smart Money confirmation should be required for high-priority alerts (`buy_count >= 2` or positive netflow)
- Liquidity must remain above alert floor at alert time

**Volume Spike Detection:**

```python
def detect_volume_spike(token, current_metrics, db) -> Optional[Anomaly]:
    """
    Compare current volume against rolling average.
    Uses relative comparison — a 10x on $50k volume matters
    more than a 2x on $5M volume.
    """
    history = db.get_volume_history(token.id, hours=48)
    
    if len(history) < 3:
        return None  # Need minimum data points
    
    avg_volume = sum(h.volume_usd for h in history) / len(history)
    
    if avg_volume == 0:
        return None
    
    multiplier = current_metrics.volume_usd / avg_volume
    
    if multiplier >= 3.0:
        return Anomaly(
            type="volume_spike",
            data={
                "current_volume": current_metrics.volume_usd,
                "avg_volume": avg_volume,
                "multiplier": round(multiplier, 1)
            }
        )
    return None
```

**Holder Count Acceleration:**

```python
def detect_holder_acceleration(token, current_metrics, db) -> Optional[Anomaly]:
    """
    Flag tokens where holder count is growing abnormally fast.
    """
    history = db.get_volume_history(token.id, hours=24)
    
    if len(history) < 2 or not token.baseline_holder_count:
        return None
    
    oldest = history[0].holder_count or token.baseline_holder_count
    newest = current_metrics.holder_count
    
    if oldest == 0:
        return None
    
    growth_pct = (newest - oldest) / oldest
    
    # >100% holder growth in 24h is noteworthy
    if growth_pct >= 1.0 and newest >= 50:  # min 50 holders to avoid noise
        return Anomaly(
            type="holder_acceleration",
            data={
                "previous_holders": oldest,
                "current_holders": newest,
                "growth_pct": round(growth_pct * 100, 1)
            }
        )
    return None
```

**Smart Money Check (expensive — only on anomaly):**

```python
def fetch_smart_money_activity(token, api_key, db) -> SmartMoneyData:
    """
    Check if Smart Money wallets have been trading this token.
    Cost: 5 credits per call. ONLY called when volume anomaly detected.
    """
    response = requests.post(
        f"{NANSEN_API_BASE}/smart-money/dex-trades",
        headers={"apiKey": api_key, "Content-Type": "application/json"},
        json={
            "chains": [token.chain],
            "smFilter": ["180D Smart Trader", "Fund", "Smart Trader", "30D Smart Trader"],
            "excludeSmFilter": [],
            "pagination": {"page": 1, "recordsPerPage": 50}
        }
    )
    
    credits_used = int(response.headers.get("X-Nansen-Credits-Used", 0))
    log_credit_usage(db, "smart-money/dex-trades", credits_used)
    
    trades = response.json().get("data", [])
    
    # Filter for our specific token
    relevant_trades = [
        t for t in trades
        if t.get("tokenBoughtAddress", "").lower() == token.token_address.lower()
        or t.get("tokenSoldAddress", "").lower() == token.token_address.lower()
    ]
    
    buys = [t for t in relevant_trades if t["tokenBoughtAddress"].lower() == token.token_address.lower()]
    sells = [t for t in relevant_trades if t["tokenSoldAddress"].lower() == token.token_address.lower()]
    
    return SmartMoneyData(
        has_smart_money=len(buys) > 0,
        buy_count=len(buys),
        sell_count=len(sells),
        total_buy_usd=sum(t.get("valueInUsd", 0) for t in buys),
        unique_buyers=len(set(t["address"] for t in buys)),
        trades=relevant_trades[:10]  # Keep top 10 for summary
    )
```

### 4.7 Alert Generation

**v1.2 Confidence Scoring (Smart Money as credibility booster, not hard gate):**

- `+2` volume anomaly
- `+1` holder acceleration
- `+2` Smart Money buy activity
- `+1` strong liquidity (>= configured high-liquidity threshold)

Map score to label:

- `0-2`: Low
- `3-4`: Medium
- `5-6`: High

Telegram alert payload should include a machine-readable parameter block:

- Confidence label and score (e.g. `High (5/6)`)
- Trigger signals (volume multiplier, holder growth %, Smart Money buys/sells)
- Core metrics at alert time (mcap, liquidity, 24h volume, holders)

**Claude API Summary:**

```python
import anthropic

def generate_alert_summary(token, anomalies: list, sm_data=None) -> str:
    """
    Use Claude to produce a concise, actionable alert.
    Cost: ~$0.005 per alert (minimal tokens).
    """
    client = anthropic.Anthropic()
    
    # Build structured context
    context = {
        "token": {
            "symbol": token.symbol,
            "chain": token.chain,
            "age_hours": (datetime.utcnow() - token.discovered_at).total_seconds() / 3600,
            "market_cap_usd": token.market_cap_usd,
            "liquidity_usd": token.liquidity_usd,
            "holder_count": token.holder_count,
        },
        "anomalies": [
            {"type": a.type, "data": a.data} for a in anomalies
        ]
    }
    
    if sm_data and sm_data.has_smart_money:
        context["smart_money"] = {
            "buy_count": sm_data.buy_count,
            "unique_buyers": sm_data.unique_buyers,
            "total_buy_usd": sm_data.total_buy_usd,
        }
    
    response = client.messages.create(
        model="claude-sonnet-4-20250514",
        max_tokens=300,
        system="You produce ultra-concise crypto token alert summaries. Max 5 lines. Include: token name, chain, what triggered the alert, key metrics, and a risk note. No fluff. No financial advice. Format for Telegram (use bold markdown).",
        messages=[{
            "role": "user",
            "content": f"Generate alert summary:\n{json.dumps(context, indent=2)}"
        }]
    )
    
    return response.content[0].text
```

**Telegram Delivery:**

```python
import telegram

async def send_telegram_alert(bot_token: str, chat_id: str, token, summary: str):
    """Send formatted alert to Telegram."""
    bot = telegram.Bot(token=bot_token)
    
    # Build DexScreener link
    if token.chain == "solana":
        dex_link = f"https://dexscreener.com/solana/{token.token_address}"
    else:
        dex_link = f"https://dexscreener.com/base/{token.token_address}"
    
    message = f"""🔔 *On-Chain Radar Alert*

{summary}

🔗 [DexScreener]({dex_link}) | [Nansen](https://app.nansen.ai/token/{token.token_address}?chain={token.chain})"""
    
    await bot.send_message(
        chat_id=chat_id,
        text=message,
        parse_mode="Markdown",
        disable_web_page_preview=True
    )
```

---

## 5. Directory Structure

```
onchain-radar/
├── README.md
├── requirements.txt
├── .env.example                # Template for API keys
├── .env                        # Actual keys (gitignored)
├── config.yaml                 # Tunable parameters
│
├── src/
│   ├── __init__.py
│   ├── main.py                 # Entry point / CLI
│   │
│   ├── discovery/
│   │   ├── __init__.py
│   │   ├── dex_listener.py     # WebSocket pool listeners (Base + Solana)
│   │   ├── nansen_scanner.py   # Nansen Token Screener discovery
│   │   └── quality_filter.py   # Rug detection & quality checks
│   │
│   ├── monitoring/
│   │   ├── __init__.py
│   │   ├── engine.py           # Main monitoring loop
│   │   ├── anomaly.py          # Anomaly detection logic
│   │   └── nansen_client.py    # Nansen API wrapper with credit tracking
│   │
│   ├── alerting/
│   │   ├── __init__.py
│   │   ├── summarizer.py       # Claude API alert generation
│   │   └── telegram_bot.py     # Telegram delivery
│   │
│   ├── db/
│   │   ├── __init__.py
│   │   ├── models.py           # SQLite schema & migrations
│   │   └── queries.py          # Database access layer
│   │
│   └── utils/
│       ├── __init__.py
│       ├── config.py           # Config loader
│       ├── logging.py          # Structured logging
│       └── credits.py          # Credit budget tracking & guards
│
├── scripts/
│   ├── setup_db.py             # Initialize database
│   ├── test_nansen.py          # Verify Nansen API key & check credit costs
│   ├── test_telegram.py        # Send test message to Telegram
│   └── backfill.py             # Backfill watchlist from Nansen screener
│
├── cron/
│   └── crontab.example         # Example crontab entries
│
├── data/
│   └── radar.db                # SQLite database (gitignored)
│
└── logs/                       # Log files (gitignored)
```

---

## 6. Configuration

**config.yaml:**

```yaml
# Chains to monitor
chains:
  - solana
  - base

# Discovery settings
discovery:
  # DEX listener
  solana_rpc_ws: "wss://api.mainnet-beta.solana.com"  # upgrade to Helius/QuickNode for reliability
  base_rpc_ws: "wss://base-mainnet.g.alchemy.com/v2/YOUR_KEY"  # or public RPC
  
  # Nansen scanner schedule (cron expression)
  nansen_scan_interval_hours: 1
  nansen_max_token_age_days: 7
  nansen_only_smart_money: false
  nansen_page_size: 200
  nansen_max_candidates_per_scan: 40
  target_market_cap_usd: 400000
  market_cap_band_pct: 0.5
  min_discovery_liquidity_usd: 50000
  min_discovery_volume_24h_usd: 100000
  bankr_enabled: false
  flaunch_enabled: false

# Quality filters
filters:
  min_liquidity_usd: 5000
  allowed_pairs:
    solana: ["So11111111111111111111111111111111111111112", "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"]  # SOL, USDC
    base: ["0x4200000000000000000000000000000000000006", "0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913"]  # WETH, USDC
  reject_deployers: []  # Add known rug deployer addresses here
  solana_require_mint_revoked: true
  solana_require_freeze_revoked: true

# Monitoring
monitoring:
  check_interval_hours: 2
  hot_tier_max_age_hours: 48
  warm_tier_max_age_days: 7
  max_hot_tokens: 20
  max_warm_tokens: 20

# Anomaly thresholds  
anomalies:
  volume_spike_multiplier: 3.0        # 3x rolling average
  holder_growth_pct_24h: 100          # 100% growth in 24h
  min_holders_for_alert: 50           # Don't alert on <50 holder tokens
  smart_money_min_buyers: 1           # Min SM wallets buying to flag

# Credit budget
credits:
  monthly_budget: 11000
  daily_budget_soft_limit: 350        # ~11000/30, with buffer
  alert_on_80pct_usage: true

# Alert settings
alerts:
  max_alerts_per_token_per_day: 3     # Prevent spam
  cooldown_minutes: 60                # Min time between alerts for same token
  claude_model: "claude-sonnet-4-20250514"  # cheapest model that's good enough
  high_liquidity_usd: 50000           # +1 confidence point if liquidity >= this value

# Telegram
telegram:
  # Set in .env: TELEGRAM_BOT_TOKEN, TELEGRAM_CHAT_ID
  enabled: true
```

**.env.example:**

```bash
# Required
NANSEN_API_KEY=your_nansen_api_key_here

# Required for alerts
TELEGRAM_BOT_TOKEN=123456:ABC-DEF...
TELEGRAM_CHAT_ID=your_chat_id_here

# Required for alert summaries
ANTHROPIC_API_KEY=sk-ant-...

# Optional — better RPC endpoints (recommended for production)
SOLANA_RPC_WS=wss://mainnet.helius-rpc.com/?api-key=YOUR_KEY
BASE_RPC_WS=wss://base-mainnet.g.alchemy.com/v2/YOUR_KEY
BASE_RPC_HTTP=https://base-mainnet.g.alchemy.com/v2/YOUR_KEY
```

---

## 7. Cron Schedule

```crontab
# Discovery: Nansen Token Screener scan (every 1 hour)
0 * * * * cd /path/to/onchain-radar && python -m src.main discover >> logs/discover.log 2>&1

# Monitoring: Check watchlisted tokens (every 2 hours)
15 */2 * * * cd /path/to/onchain-radar && python -m src.main monitor >> logs/monitor.log 2>&1

# Maintenance: Update tiers, archive old tokens (daily at 3am)
0 3 * * * cd /path/to/onchain-radar && python -m src.main maintain >> logs/maintain.log 2>&1

# Credit report: Daily usage summary to Telegram (daily at 8am)
0 8 * * * cd /path/to/onchain-radar && python -m src.main credit-report >> logs/credits.log 2>&1
```

**Note:** The DEX pool listener runs as a **persistent process**, not a cron job. Use systemd, pm2, or screen/tmux:

```bash
# systemd service example
[Unit]
Description=On-Chain Radar DEX Listener
After=network.target

[Service]
Type=simple
User=your_user
WorkingDirectory=/path/to/onchain-radar
ExecStart=/path/to/venv/bin/python -m src.main listen
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
```

---

## 8. Dependencies

**requirements.txt:**

```
# Core
requests>=2.31.0
pyyaml>=6.0
python-dotenv>=1.0

# Database
# (sqlite3 is built-in)

# Solana
solana>=0.34.0
solders>=0.21.0
websockets>=12.0

# EVM (Base)
web3>=6.15.0

# Telegram
python-telegram-bot>=20.0

# Claude API (for alert summaries)
anthropic>=0.34.0

# Utilities
structlog>=24.0
schedule>=1.2.0
```

---

## 9. Deployment

### Minimum VPS Requirements

- **CPU:** 1 vCPU
- **RAM:** 1 GB
- **Storage:** 10 GB (SQLite DB + logs)
- **OS:** Ubuntu 22.04+
- **Network:** Stable internet (WebSocket connections need uptime)

### Recommended Providers (EU region for Georgia latency)

| Provider | Spec | Price |
|----------|------|-------|
| Hetzner CX22 | 2 vCPU, 4GB RAM, 40GB | ~€4.50/mo |
| Contabo VPS S | 4 vCPU, 8GB RAM, 200GB | ~€6.00/mo |
| OVH Starter | 1 vCPU, 2GB RAM, 20GB | ~€3.50/mo |

### Total Monthly Cost

| Item | Cost |
|------|------|
| VPS (Hetzner CX22) | ~€4.50 ($5) |
| Nansen Pro subscription | $49 |
| Nansen credits (10k) | $10 |
| Claude API (alerts) | ~$2-5 |
| RPC providers (free tiers) | $0 |
| **Total** | **~$66-69/mo** |

**Optional upgrades:**
- Helius Developer plan for better Solana RPC: +$49/mo
- Alchemy Growth plan for better Base RPC: +$49/mo
- (Start with free tiers. Upgrade only if WebSocket reliability is an issue)

---

## 10. Build Order

### Phase 1: Foundation (Day 1-2)
1. Set up VPS, Python venv, project structure
2. Create SQLite database schema
3. Set up Telegram bot (BotFather → get token → test message)
4. Write Nansen API client wrapper with credit tracking
5. **Test:** Verify Nansen API key works. Make a token-screener call. Check actual credit cost

### Phase 2: Discovery (Day 3-5)
6. Implement Nansen Token Screener discovery
7. Implement quality filter
8. Set up cron for Nansen discovery scans
9. **Test:** Run discovery, verify tokens appear in DB with correct fields

### Phase 3: Monitoring (Day 5-7)
10. Implement monitoring engine with tiered checking
11. Implement anomaly detection (volume spike, holder acceleration)
12. Implement Smart Money lookup (triggered by anomaly only)
13. Implement credit budget guards
14. **Test:** Manually insert a known active token, run monitoring, verify anomaly detection

### Phase 4: Alerting (Day 7-8)
15. Implement Claude alert summarizer
16. Implement Telegram alert delivery
17. Wire up: anomaly detected → summarize → send
18. **Test:** Trigger a test alert end-to-end

### Phase 5: DEX Listener (Day 8-10)
19. Implement Solana Raydium pool listener
20. Implement Base Uniswap/Aerodrome pool listener
21. Set up as systemd service
22. **Test:** Run listener, verify new pools appear in DB within minutes

### Phase 6: Hardening (Day 10-14)
23. Add error handling, retry logic, reconnection for WebSockets
24. Add daily credit usage report to Telegram
25. Add log rotation
26. Test full pipeline end-to-end for 3-5 days
27. Tune anomaly thresholds based on real data

---

## 11. Known Risks & Limitations

| Risk | Mitigation |
|------|------------|
| Nansen API credit costs may differ from docs | Test actual costs before building pipeline. Budget conservatively |
| Free Solana RPC WebSocket drops frequently | Implement reconnection logic. Upgrade to Helius if needed |
| High noise in launch feeds (especially <24h tokens) | Use launch feeds as secondary intake only; prioritize momentum-band candidates |
| Smart Money data is delayed (Nansen labels update periodically) | Accept this limitation. You're looking for "early", not "first" |
| Honeypot/rug detection is imperfect | Never treat alerts as buy signals. Always verify manually on DexScreener |
| LLM summarization adds latency (~2-3 seconds per alert) | Acceptable for this use case. Not time-critical |
| SQLite won't scale to millions of tokens | It doesn't need to. Max ~500 active tokens at any time. SQLite is fine |

## 11.1 Additional Risks Identified (v1.1)

| Risk | Why It Matters | Mitigation |
|------|----------------|------------|
| Tier caps may drift in implementation | Spec says max HOT/WARM counts, but uncapped queries can silently exceed budget | Enforce `LIMIT` at query layer + cycle preflight projection + alert when caps are exceeded |
| Broad Smart Money queries + client-side filtering | Can miss token-specific trades due to pagination windows | Prefer token-scoped TGM endpoints first; use Smart Money endpoints as second-stage enrichment |
| Relative-only anomaly thresholds | 3x spikes on tiny baselines produce low-quality alerts | Add absolute floors (min volume delta, min liquidity, min notional) |
| SQLite write contention (`database is locked`) | Listener + cron jobs perform concurrent writes | Enable WAL mode, set busy timeout, add retry wrapper, keep transactions short |
| RPC and event parsing drift | DEX contracts/programs and log formats change | Add contract/program allowlist versioning and canary checks with alerting |
| Alert delivery failure without replay | Telegram/LLM transient errors can drop alerts | Add pending-alert retry queue and dead-letter log |

### SQLite Reliability Defaults (required for v1.1)

Apply these PRAGMAs at DB initialization:

```sql
PRAGMA journal_mode=WAL;
PRAGMA synchronous=NORMAL;
PRAGMA busy_timeout=5000;
PRAGMA foreign_keys=ON;
```

### Detection Quality Guardrails (required for v1.1)

Do not emit a high-priority anomaly unless all are true:

- Relative trigger: volume >= 3.0x rolling average
- Absolute trigger: volume increase >= $50,000 over rolling average
- Liquidity floor: current liquidity >= $25,000
- Market sanity: holder_count >= 50 and token age <= 7 days

These hard floors reduce false positives from low-liquidity microcaps.

---

## 12. Future Enhancements (Out of Scope for v1)

- **Wallet clustering:** Track deployer → connected wallets → check if cluster is accumulating
- **Social signal overlay:** Scrape CT mentions and correlate with on-chain anomalies
- **Backtesting framework:** Replay historical data to evaluate filter effectiveness
- **Web dashboard:** Simple Flask/Streamlit UI for watchlist management
- **Multi-chain expansion:** Arbitrum, Polygon, Ethereum mainnet
- **DEX Screener API integration:** Free, good for price/volume data, reduces Nansen credit usage
- **Allium integration:** If/when they release an accessible pricing tier, use for raw on-chain queries that Nansen doesn't cover

---

## 13. Evaluation Criteria for Agent Review

Before implementing, the reviewing agent should verify:

1. **Nansen API credit costs:** Make test calls to `/v1/token-screener`, `/v1/tgm/flows`, `/v1/smart-money/dex-trades` and confirm actual credit deductions match this spec
2. **Solana RPC free tier reliability:** Test WebSocket connection to public Solana RPC for 24 hours. Count disconnections
3. **Base RPC availability:** Confirm chosen Base RPC supports `eth_subscribe` for log events (some free tiers don't)
4. **Telegram bot rate limits:** Confirm the bot can send 10-20 messages per hour without hitting limits (Telegram allows ~30 messages/second for bots, so this is fine)
5. **Quality filter effectiveness:** Run the Nansen Token Screener query manually and assess what percentage of returned tokens are obvious junk vs. potentially interesting
6. **Token Screener response schema:** Verify the actual JSON fields returned match what's expected in the code (Nansen may have updated their API since this spec was written)

7. **Credit header accuracy:** Confirm `X-Nansen-Credits-Used` is present on all used endpoints and matches account deductions
8. **Cap enforcement:** Validate HOT/WARM limits are respected at runtime and reported in daily credit report
9. **SQLite lock resilience:** Run listener + monitor concurrently for 24h and confirm no unhandled `database is locked` failures
10. **Momentum-band precision:** Validate that >=70% of discovered candidates satisfy target age/mcap/liquidity/volume band in live responses
