#!/usr/bin/env python3
# -*- coding: utf-8 -*-
# WebSocket 版 Polymarket 15m Up/Down 机器人（严格“异步单边买入”+ 概率强方向止损版）
#
# v6.2.2-fixed16（基于你贴的 v6.2.2-fixed15，再修复：
# 1) COMPLETESET_EDGE 默认改为 0.01 -> target_total≈0.99（不再卡死在 0.97）
# 2) 最后 60 秒追方向：允许从空仓直接追；且强方向时允许在 MAX_NAKED_GAP_SHARES 内保持裸露，不强制补另一边）
#
# 依赖：
#   pip install websockets aiohttp py-clob-client

import os
import time
import json
import math
import asyncio
import logging
import inspect
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple
from collections import deque

import aiohttp
import websockets

# ==========================================================
# LIVE via py-clob-client
# ==========================================================
try:
    from py_clob_client.client import ClobClient
    from py_clob_client.clob_types import OrderArgs, OrderType
    from py_clob_client.order_builder.constants import BUY
except Exception:
    ClobClient = None
    OrderArgs = None
    OrderType = None
    BUY = None

# =========================
# CONFIG
# =========================
DRY_RUN: bool = False

LIVE_CONFIRM: bool = True
CANCEL_OPEN_ORDERS_ON_EXIT: bool = True

GAMMA_API = "https://gamma-api.polymarket.com"
CLOB_API = "https://clob.polymarket.com"

# CLOB WSS
CLOB_WSS_MARKET = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
CLOB_WSS_USER = "wss://ws-subscriptions-clob.polymarket.com/ws/user"
# RTDS WSS
RTDS_WSS = "wss://ws-live-data.polymarket.com"

POLY_HOST = "https://clob.polymarket.com"
POLY_CHAIN_ID = 137

POLY_PRIVATE_KEY = os.getenv("POLY_PRIVATE_KEY", "")
POLY_FUNDER = os.getenv("POLY_FUNDER", "")
POLY_SIGNATURE_TYPE = int(os.getenv("POLY_SIGNATURE_TYPE", "1"))  # 0=EOA, 1=Magic/Email
POLY_NEGRISK: bool = False

ASSETS = [
    ("btc", "BTCUSDT"),
    #("eth", "ETHUSDT"),
    #("sol", "SOLUSDT"),
    #("xrp", "XRPUSDT"),
]

START_CASH = float(os.getenv("START_CASH", "50"))
MAX_TOTAL_USD = float(os.getenv("MAX_TOTAL_USD", str(START_CASH)))

# ✅ 允许末段强方向保持的最大裸露（你要“追方向”就必须允许一定裸露，否则必然被补齐逻辑抵消）
# 建议：小资金用 10~30。默认给 25，你也可用环境变量覆盖。
MAX_NAKED_GAP_SHARES = int(os.getenv("MAX_NAKED_GAP_SHARES", "25"))

ENABLE_FORCE_HEDGE = True

SECOND_LEG_ALLOW_CAP_ONLY = True
SECOND_LEG_CAP_ONLY_AFTER_SEC = 30
SECOND_LEG_USE_TAKER = True

PAIR_SHARES = 5

# =========================
# Layering / small-bankroll settings
# =========================
MIN_ORDER_SHARES = 5

ENABLE_LAYERING = True
NUM_LAYERS = 3
LAYER_STEP_TICKS = 2

SINGLE_MARKET_ONLY = True

EDGE_DIR_THRESH = 0.06

MIN_SHARES_PER_ORDER = 5
INTEGER_SHARES = True

# ✅ dust-gap（零头裸露）处理
LOT_SIZE = int(MIN_ORDER_SHARES)
DUST_GAP_ALLOW = max(0, LOT_SIZE // 2)  # 5 -> 2
ALLOW_DIR_WITH_DUST_GAP = True

SPREAD_TOL = 0.05
OB_STALE_MS = 2000
REQUIRE_BOOK_SNAPSHOT = True
DEFAULT_TICK = 0.01
MIN_PRICE = 0.01
MAX_PRICE = 0.99

# ✅ 修复点 1：默认 COMPLETESET_EDGE 从 0.03 改为 0.01（target_total≈0.99）
# 你也可以 export COMPLETESET_EDGE=0.015 / 0.02 自己调
COMPLETESET_EDGE = float(os.getenv("COMPLETESET_EDGE", "0.01"))

# ==========================================================
# Underpriced / 低估校验
# ==========================================================
FIRST_LEG_REQUIRE_PROFIT_EDGE = True
FIRST_LEG_ALLOW_MAKER_LOCK = True
FIRST_LEG_REQUIRE_HIT_PROB = True
FIRST_LEG_MIN_HIT_PROB = 0.20
FIRST_LEG_HIT_MIN_SAMPLES = 30  # keep in sync with CHEAP_MIN_SAMPLES

# 方向单低估过滤：ask <= fair_prob - margin
DIR_VALUE_FILTER_ENABLE = True
DIR_VALUE_MARGIN = 0.01

# ==========================================================
# 动态加单（Scale-in / 叠加 complete-set）
# ==========================================================
ENABLE_SCALE_IN = True
SCALE_IN_COOLDOWN_SEC = 8
SCALE_IN_STEP_SHARES = PAIR_SHARES
SCALE_IN_IMPROVE_EPS = 0.002
SCALE_IN_MAX_PAIRED_SHARES_PER_MARKET = 40
FEE_BUFFER = 0.000

ORDER_TTL_SEC = 180
MAX_OPEN_ORDERS = 20
MIN_REQUOTE_SEC = 10.0
MIN_REPRICE_DELTA_TICKS = 2
RECONCILE_MIN_INTERVAL_SEC = 6.0

# ==========================================================
# 持仓监控 / 对账（本地账本 + Data-API 轮询）
# ==========================================================
DATA_API = "https://data-api.polymarket.com"

POSITION_MONITOR_ENABLE = os.getenv("POSITION_MONITOR_ENABLE", "1") == "1"
POSITION_POLL_SEC = float(os.getenv("POSITION_POLL_SEC", "6"))
POSITION_SYNC_ENABLE = os.getenv("POSITION_SYNC_ENABLE", "1") == "1"
# 允许的“本地 vs API”持仓误差（shares）
POSITION_MISMATCH_SHARES = float(os.getenv("POSITION_MISMATCH_SHARES", "0.75"))
POSITION_LOG_JSONL = os.getenv("POSITION_LOG_JSONL", "pm_positions_log.jsonl")

# ==========================================================
# 自动 Redeem（盘结束后，轮询 redeemable=true，发现可redeem就上链调用 redeemPositions）
# 注意：redeem 只有在 UMA/Adapter 报告 payouts 之后才会变成 redeemable（通常晚于 end_ts）。
# ==========================================================
AUTO_REDEEM_ENABLE = os.getenv("AUTO_REDEEM_ENABLE", "1") == "1"
AUTO_REDEEM_CHECK_SEC = float(os.getenv("AUTO_REDEEM_CHECK_SEC", "20"))
AUTO_REDEEM_MAX_WAIT_SEC = float(os.getenv("AUTO_REDEEM_MAX_WAIT_SEC", "3600"))  # 最多等1小时
AUTO_REDEEM_LOG_EVERY_SEC = float(os.getenv("AUTO_REDEEM_LOG_EVERY_SEC", "120"))

POLYGON_RPC_URL = os.getenv("POLYGON_RPC_URL", "")
REDEEM_PRIVATE_KEY = os.getenv("REDEEM_PRIVATE_KEY", os.getenv("POLY_PRIVATE_KEY", ""))
REDEEM_FROM_ADDRESS = os.getenv("REDEEM_FROM_ADDRESS", "")  # 可空：默认由 private key 推导
# Polymarket: collateral=USDCe, CTF=Conditional Tokens Framework
USDCe_ADDRESS = os.getenv("USDCe_ADDRESS", "0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174")
CTF_ADDRESS = os.getenv("CTF_ADDRESS", "0x4d97dcd97ec945f40cf65f87097ace5ea0476045")
HASH_ZERO_BYTES32 = "0x" + "0" * 64
BINARY_INDEXSETS = [1, 2]

DISCOVER_EVERY_SEC = 4.0
DECISION_MIN_INTERVAL_SEC = 0.20

PER_TOKEN_POST_COOLDOWN_SEC = 3.0

# ==========================================================
# CHEAP 判定参数
# ==========================================================
ENABLE_ASYMMETRIC_CHEAP = True
ENABLE_PAIR_MAKER = False

CHEAP_WINDOW = 120
CHEAP_MIN_SAMPLES = 30
CHEAP_Z = 2.5
CHEAP_MIN_DROP_PCT = 0.12
CHEAP_TRIGGER_COOLDOWN_SEC = 15.0
MIN_DELAY_BEFORE_SECOND_LEG_SEC = 2

# ===== 强制对冲（避免裸露） =====
FORCE_HEDGE_AFTER_SEC = 10
FORCE_HEDGE_USE_TAKER = True
FORCE_HEDGE_MAX_PRICE = 0.99
FORCE_HEDGE_MAX_USD = 8.0

# ==========================================================
# 追价 + 强方向止损参数
# ==========================================================
CHASE_MAX_DELTA = 0.03
STRONG_DIR_P = 0.93
LAST_STAGE_SEC = 60
STOPLOSS_MAX_PRICE = 0.97

STOPLOSS_MAX_USD = 2.5
STOPLOSS_MAX_EXTRA_SHARES = 25

# --- 最后60秒“追方向”(B) ---
LAST_STAGE_DIR_ENABLE = True
LAST_STAGE_DIR_COOLDOWN_SEC = 8

# ✅ 修复点 2：最后阶段追方向不再用 2.5 美元卡死（你要能买 5 股 @0.9，预算至少 4.5）
# 你可 export LAST_STAGE_DIR_MAX_USD=10 / 15 自己调
LAST_STAGE_DIR_MAX_USD = float(os.getenv("LAST_STAGE_DIR_MAX_USD", "8.0"))
LAST_STAGE_DIR_MAX_EXTRA_SHARES = int(os.getenv("LAST_STAGE_DIR_MAX_EXTRA_SHARES", str(STOPLOSS_MAX_EXTRA_SHARES)))

# 是否要求“仍然可补齐(sum<1)”才追方向：你之前的要求是要保证 up+down<1，所以默认 True
LAST_STAGE_DIR_REQUIRE_SUM = True
LAST_STAGE_DIR_USE_TAKER = True

# ✅ 关键：原来是 0.97，几乎永远达不到；改为 1.0（等价于要求 askSum < 1）
LAST_STAGE_DIR_REQUIRE_PAIRSUM_LT = float(os.getenv("LAST_STAGE_DIR_REQUIRE_PAIRSUM_LT", "1.0"))

LAST_STAGE_DIR_USD_MULT_MAX = 3.0

HEDGE_IGNORE_SPREAD_FILTER = True
HEDGE_IGNORE_BADQUOTE_FILTER = True

# 概率模型配置
VOL_WINDOW_SEC = 120
VOL_MIN_SAMPLES = 30
MIN_SIGMA_PER_S = 1e-6
DEFAULT_SIGMA_PER_S = 0.0006

STRICT_COMPLETESET_SUM = True
STRICT_SUM_EPS = 1e-9

DONE_EPS_SHARES = 1e-6

REST_BOOK_COOLDOWN_SEC = 2.0
REST_BOOK_MAX_AGE_MS = 1800
PC_BOOK_DIVERGE_ABS = 0.12
PC_BOOK_DIVERGE_REL = 0.25

# =========================
# Logging（中文）
# =========================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("pm-15m-bot-ws")

# =========================
# Helpers
# =========================
def now_ts() -> int:
    return int(time.time())

def floor_to_15m(ts: int) -> int:
    return ts - (ts % 900)

def clamp(x: float, lo: float, hi: float) -> float:
    return max(lo, min(hi, x))

def safe_float(x: Any) -> Optional[float]:
    try:
        if x is None:
            return None
        return float(x)
    except Exception:
        return None

def maybe_json_list(x: Any) -> Any:
    if isinstance(x, list):
        return x
    if isinstance(x, str):
        s = x.strip()
        if (s.startswith("[") and s.endswith("]")) or (s.startswith("{") and s.endswith("}")):
            try:
                return json.loads(s)
            except Exception:
                return x
    return x

def floor_to_tick(price: float, tick: float) -> float:
    if tick <= 0:
        return price
    return math.floor(price / tick) * tick

def ceil_to_tick(price: float, tick: float) -> float:
    if tick <= 0:
        return price
    return math.ceil(price / tick) * tick

def fmt_money(x: float) -> str:
    return f"{x:.2f}"

def fmt_px(x: float) -> str:
    return f"{x:.4f}"

async def cancel_and_gather(tasks: List[asyncio.Task], tag: str = "tasks", timeout: float = 3.0):
    if not tasks:
        return
    for t in tasks:
        t.cancel()
    try:
        await asyncio.wait_for(asyncio.gather(*tasks, return_exceptions=True), timeout=timeout)
    except asyncio.TimeoutError:
        log.info(f"[{tag}] cancel+gather 超时（{timeout}s），继续退出/切换。")

def _norm_addr(a: str) -> str:
    return (a or "").strip().lower()

def _trade_ts_sec(t: Dict[str, Any]) -> Optional[int]:
    for k in ("timestamp", "created_at", "createdAt", "time", "ts"):
        v = t.get(k)
        f = safe_float(v)
        if f is None:
            continue
        if f > 1e12:
            return int(f // 1000)
        if f > 1e10:
            return int(f // 1000)
        if f > 1e8:
            return int(f)
    return None

def _extract_addr_any(obj: Any) -> List[str]:
    out: List[str] = []
    if isinstance(obj, str):
        out.append(obj)
        return out
    if isinstance(obj, dict):
        for k in ("address", "user", "trader", "wallet", "maker_address", "taker_address", "makerAddress", "takerAddress", "user_address"):
            v = obj.get(k)
            if isinstance(v, str):
                out.append(v)
        for k in ("maker", "taker", "userObj", "traderObj"):
            v = obj.get(k)
            if isinstance(v, dict):
                out.extend(_extract_addr_any(v))
    return out

def _trade_involves_addr(t: Dict[str, Any], addr: str) -> bool:
    a = _norm_addr(addr)
    if not a:
        return False
    for k in ("maker_address", "makerAddress", "taker_address", "takerAddress", "user", "user_address", "trader", "address", "wallet"):
        v = t.get(k)
        if isinstance(v, str) and _norm_addr(v) == a:
            return True
    for k in ("maker", "taker", "userObj", "traderObj"):
        v = t.get(k)
        if isinstance(v, dict):
            for cand in _extract_addr_any(v):
                if _norm_addr(cand) == a:
                    return True
    return False

def lot_optimal_hedge_shares(gap_filled: int, open_cover_on_hedge_side: int, lot: int) -> int:
    lot = max(1, int(lot))
    need_raw = max(0, int(abs(gap_filled)) - int(open_cover_on_hedge_side))
    if need_raw <= 0:
        return 0
    k = int(round(float(need_raw) / float(lot)))
    k = max(0, k)
    hedge = k * lot
    if hedge <= 0:
        if need_raw >= (lot - need_raw):
            return lot
        return 0
    return hedge

# =========================

# =========================
# 持仓监控/对账 & 自动 Redeem 后台任务
# =========================
async def positions_monitor_loop(bot: "CompleteSetMakerBotWS", session: aiohttp.ClientSession, stop_evt: asyncio.Event):
    """周期性拉取 Data-API positions，对当前 markets 的 tokenId size 做对账；必要时回写 bot.state.filled_total。"""
    if not POSITION_MONITOR_ENABLE:
        return
    user = (POLY_FUNDER or "").strip()
    if not user:
        log.info("[POS-MON] POLY_FUNDER 为空，跳过持仓监控")
        return

    last_ok = 0.0
    while not stop_evt.is_set():
        await asyncio.sleep(max(1.0, POSITION_POLL_SEC))
        if stop_evt.is_set():
            break

        active_slugs = set([m.slug for m in (bot.markets or [])])
        if not active_slugs:
            continue

        rows = await data_api_get_positions(session, user, size_threshold=0.0, limit=500)
        noww = time.time()

        # 仅保留当前15m盘
        cur = [r for r in rows if str(r.get("slug") or "") in active_slugs]
        # asset=token_id, size=shares
        api_sz: Dict[str, float] = {}
        for r in cur:
            tok = r.get("asset")
            sz = safe_float(r.get("size"))
            if tok is None or sz is None:
                continue
            api_sz[_token_key(tok)] = float(sz)

        snap = {
            "ts": int(noww),
            "active_slugs": sorted(active_slugs),
            "api": api_sz,
            "local": {k: float(v) for k, v in bot.state.filled_total.items() if k in api_sz},
            "ws_online": bool(getattr(bot, "user_ws_online", False)),
        }
        _jsonl_append(POSITION_LOG_JSONL, snap)

        # 对账：如果差异过大，用 API size 修正本地 filled_total（只修 shares，不动成本）
        if POSITION_SYNC_ENABLE:
            fixed = 0
            for tok, sz in api_sz.items():
                local = float(bot.state.filled_total.get(tok, 0.0))
                if abs(local - sz) >= POSITION_MISMATCH_SHARES:
                    bot.state.filled_total[tok] = float(sz)
                    fixed += 1
            if fixed > 0:
                log.info(f"[POS-MON] 对账修正 {fixed} 个 token 的 shares（阈值={POSITION_MISMATCH_SHARES}）")

        # 心跳
        if noww - last_ok > 60:
            last_ok = noww
            total = sum(api_sz.values())
            log.info(f"[POS-MON] 当前盘 API 持仓合计 {total:.2f} shares | tokens={len(api_sz)}")

async def auto_redeem_worker(
    session: aiohttp.ClientSession,
    pending_q: "asyncio.Queue[List[str]]",
    stop_evt: asyncio.Event,
):
    """监听“已结束盘”的 slug，持续轮询 redeemable positions，发现可redeem就执行 redeemPositions。"""
    if not AUTO_REDEEM_ENABLE:
        return
    user = (POLY_FUNDER or "").strip()
    if not user:
        log.info("[REDEEM] POLY_FUNDER 为空，跳过自动 redeem")
        return

    pending: Dict[str, float] = {}          # slug -> deadline_ts
    redeemed_cond: set = set()              # conditionId 已尝试redeem，避免重复轰炸
    last_log = 0.0

    while not stop_evt.is_set():
        # 1) 吃队列：加入新的结束盘
        try:
            slugs = pending_q.get_nowait()
            noww = time.time()
            for s in slugs:
                pending[str(s)] = noww + float(AUTO_REDEEM_MAX_WAIT_SEC)
            pending_q.task_done()
        except asyncio.QueueEmpty:
            pass

        # 2) 清理超时
        noww = time.time()
        pending = {s: dl for s, dl in pending.items() if dl > noww}
        if not pending:
            await asyncio.sleep(1.0)
            continue

        # 3) 拉 redeemable positions（注意：只有 payout 已 report 才会出现 redeemable=true）
        rows = await data_api_get_positions(session, user, size_threshold=0.0, redeemable=True, limit=500)
        redeem_rows = [r for r in rows if str(r.get("slug") or "") in pending]

        # 4) 按 conditionId 去重（同一 conditionId 可能返回2行：UP/DOWN）
        conds: Dict[str, Dict[str, Any]] = {}
        for r in redeem_rows:
            cid = str(r.get("conditionId") or "")
            if not (cid.startswith("0x") and len(cid) == 66):
                continue
            # 只要用户在这个 market 有任何可redeem份额，就尝试redeem一次
            if cid not in conds:
                conds[cid] = r

        if conds:
            for cid, r in conds.items():
                if cid in redeemed_cond:
                    continue
                # 仅当你真的持有赢家（redeemable=true）才会在这里
                if _can_redeem_onchain():
                    tx = await redeem_positions_onchain(cid)
                    redeemed_cond.add(cid)
                    _jsonl_append(POSITION_LOG_JSONL, {"ts": int(time.time()), "redeem": {"conditionId": cid, "tx": tx, "slug": r.get("slug")}})
                else:
                    # 无法自动上链 => 记录提示（你可以用 UI/自写脚本 redeem）
                    redeemed_cond.add(cid)
                    log.info(f"[REDEEM] 发现可redeem：slug={r.get('slug')} cond={cid[:10]}… 但缺少 POLYGON_RPC_URL/REDEEM_PRIVATE_KEY 或 web3.py")
        else:
            # 周期性提示仍在等待 payout report
            if time.time() - last_log > AUTO_REDEEM_LOG_EVERY_SEC:
                last_log = time.time()
                log.info(f"[REDEEM] 等待可redeem… pending_slugs={len(pending)}（Data-API redeemable=true 暂无）")

        await asyncio.sleep(max(2.0, AUTO_REDEEM_CHECK_SEC))

# Market resolution (Gamma REST)
# =========================
@dataclass
class MarketInfo:
    slug: str
    up_token: str
    down_token: str
    underlying: str
    start_ts: int
    market_id: Optional[str] = None

    @property
    def end_ts(self) -> int:
        return int(self.start_ts + 900)

async def http_get_json(session: aiohttp.ClientSession, url: str, params: Optional[Dict[str, Any]] = None, timeout: float = 10.0) -> Any:
    async with session.get(url, params=params, timeout=timeout) as r:
        r.raise_for_status()
        return await r.json()

async def get_gamma_market_by_slug(session: aiohttp.ClientSession, slug: str) -> Optional[Dict[str, Any]]:
    url = f"{GAMMA_API}/markets/slug/{slug}"
    try:
        return await http_get_json(session, url, timeout=10.0)
    except Exception as e:
        log.info(f"[市场发现] 获取失败 slug={slug} | {e}")
        return None


# =========================
# Data-API: Positions
# =========================
def _jsonl_append(path: str, obj: Dict[str, Any]):
    try:
        with open(path, "a", encoding="utf-8") as f:
            f.write(json.dumps(obj, ensure_ascii=False) + "\n")
    except Exception:
        pass

async def data_api_get_positions(
    session: aiohttp.ClientSession,
    user: str,
    *,
    markets: Optional[List[str]] = None,
    size_threshold: float = 0.0,
    redeemable: Optional[bool] = None,
    mergeable: Optional[bool] = None,
    limit: int = 200,
    offset: int = 0,
    timeout: float = 10.0,
) -> List[Dict[str, Any]]:
    """Polymarket Data-API /positions. user 必填；market 可选（conditionId list）。"""
    params: Dict[str, Any] = {
        "user": user,
        "sizeThreshold": size_threshold,
        "limit": limit,
        "offset": offset,
        "sortBy": "TOKENS",
        "sortDirection": "DESC",
    }
    if markets:
        # docs: market 支持 csv；这里用 list -> csv
        params["market"] = ",".join(markets)
    if redeemable is not None:
        params["redeemable"] = "true" if redeemable else "false"
    if mergeable is not None:
        params["mergeable"] = "true" if mergeable else "false"

    url = f"{DATA_API}/positions"
    try:
        async with session.get(url, params=params, timeout=timeout) as r:
            r.raise_for_status()
            j = await r.json()
            return j if isinstance(j, list) else []
    except Exception as e:
        log.info(f"[POS-API] 拉取失败: {e}")
        return []

def _normalize_addr(a: str) -> str:
    return (a or "").strip().lower()

def _token_key(tok: Any) -> str:
    return str(tok)

# =========================
# Redeem (on-chain) via web3.py (optional)
# =========================
_REDEEM_ABI = [
    {
        "inputs": [
            {"internalType": "address", "name": "collateralToken", "type": "address"},
            {"internalType": "bytes32", "name": "parentCollectionId", "type": "bytes32"},
            {"internalType": "bytes32", "name": "conditionId", "type": "bytes32"},
            {"internalType": "uint256[]", "name": "indexSets", "type": "uint256[]"},
        ],
        "name": "redeemPositions",
        "outputs": [],
        "stateMutability": "nonpayable",
        "type": "function",
    }
]

def _can_redeem_onchain() -> bool:
    return bool(POLYGON_RPC_URL and REDEEM_PRIVATE_KEY)

async def redeem_positions_onchain(condition_id: str) -> Optional[str]:
    """尝试上链调用 redeemPositions。成功返回 txhash；失败返回 None。"""
    if not _can_redeem_onchain():
        return None
    try:
        from web3 import Web3  # type: ignore
    except Exception:
        log.info("[REDEEM] 缺少 web3.py（pip install web3）=> 跳过自动 redeem")
        return None

    try:
        w3 = Web3(Web3.HTTPProvider(POLYGON_RPC_URL, request_kwargs={"timeout": 20}))
        acct = w3.eth.account.from_key(REDEEM_PRIVATE_KEY)
        from_addr = acct.address
        if REDEEM_FROM_ADDRESS:
            # 允许你强制指定 from（但私钥必须能签名这个地址的交易，否则会失败）
            from_addr = Web3.to_checksum_address(REDEEM_FROM_ADDRESS)
        else:
            from_addr = Web3.to_checksum_address(from_addr)

        ctf = w3.eth.contract(address=Web3.to_checksum_address(CTF_ADDRESS), abi=_REDEEM_ABI)
        cond = condition_id
        if isinstance(cond, str) and cond.startswith("0x") and len(cond) == 66:
            cond_b32 = cond
        else:
            log.info(f"[REDEEM] conditionId 格式不对: {condition_id}")
            return None

        nonce = w3.eth.get_transaction_count(from_addr)
        gas_price = w3.eth.gas_price
        tx = ctf.functions.redeemPositions(
            Web3.to_checksum_address(USDCe_ADDRESS),
            HASH_ZERO_BYTES32,
            cond_b32,
            BINARY_INDEXSETS,
        ).build_transaction(
            {
                "from": from_addr,
                "nonce": nonce,
                "gasPrice": gas_price,
                "chainId": 137,
            }
        )
        # 估gas（可失败，失败则给个保守上限）
        try:
            gas_est = w3.eth.estimate_gas(tx)
            tx["gas"] = int(gas_est * 1.25) + 10000
        except Exception:
            tx["gas"] = 350000

        signed = w3.eth.account.sign_transaction(tx, private_key=REDEEM_PRIVATE_KEY)
        tx_hash = w3.eth.send_raw_transaction(signed.rawTransaction)
        hx = tx_hash.hex()
        log.info(f"[REDEEM] 已发起 redeemPositions cond={cond_b32[:10]}… tx={hx}")
        return hx
    except Exception as e:
        log.info(f"[REDEEM] 失败: {e}")
        return None

def resolve_up_down_tokens(m: Dict[str, Any]) -> Optional[Tuple[str, str]]:
    outcomes = maybe_json_list(m.get("outcomes"))
    clob_ids = maybe_json_list(m.get("clobTokenIds"))
    tokens = m.get("tokens")

    if isinstance(tokens, list) and tokens:
        up = down = None
        for t in tokens:
            if not isinstance(t, dict):
                continue
            name = (t.get("outcome") or t.get("name") or "").lower()
            tid = t.get("clobTokenId") or t.get("token_id") or t.get("id")
            if not tid:
                continue
            if "up" in name:
                up = str(tid)
            if "down" in name:
                down = str(tid)
        if up and down:
            return up, down

    if isinstance(outcomes, list) and isinstance(clob_ids, list) and len(outcomes) == len(clob_ids) and len(outcomes) >= 2:
        up = down = None
        for o, tid in zip(outcomes, clob_ids):
            name = str(o).lower()
            if "up" in name:
                up = str(tid)
            if "down" in name:
                down = str(tid)
        if up and down:
            return up, down

    if isinstance(clob_ids, list) and len(clob_ids) >= 2:
        return str(clob_ids[0]), str(clob_ids[1])

    return None

async def discover_current_round(session: aiohttp.ClientSession) -> List[MarketInfo]:
    start = floor_to_15m(now_ts())
    infos: List[MarketInfo] = []
    for prefix, symbol in ASSETS:
        slug = f"{prefix}-updown-15m-{start}"
        m = await get_gamma_market_by_slug(session, slug)
        if not m:
            continue
        pair = resolve_up_down_tokens(m)
        if not pair:
            log.info(f"[市场发现] 无法解析 up/down token: {slug}")
            continue
        up_token, down_token = pair

        try:
            toks = m.get("tokens")
            if isinstance(toks, list):
                brief = []
                for t in toks:
                    if isinstance(t, dict):
                        brief.append((t.get("outcome") or t.get("name"), str(t.get("clobTokenId") or t.get("id") or "")[:10] + "…"))
                log.info(f"[市场发现] {slug} | mapping={brief}")
        except Exception:
            pass

        market_id = str(m.get("id") or m.get("marketId") or m.get("market_id") or "") or None
        infos.append(MarketInfo(slug=slug, up_token=str(up_token), down_token=str(down_token), underlying=symbol, start_ts=start, market_id=market_id))
    return infos

# =========================
# Tick size (REST, 缓存)
# =========================
class TickCache:
    def __init__(self):
        self._cache: Dict[str, float] = {}
    def get(self, token: str) -> Optional[float]:
        return self._cache.get(token)
    def set(self, token: str, tick: float):
        self._cache[token] = float(tick)

async def fetch_tick_size(session: aiohttp.ClientSession, token: str) -> float:
    try:
        j = await http_get_json(session, f"{CLOB_API}/tick-size", params={"token_id": token}, timeout=10.0)
        t = safe_float(j.get("tickSize") or j.get("tick_size") or j.get("tick"))
        if t is None or t <= 0:
            return DEFAULT_TICK
        return float(t)
    except Exception:
        return DEFAULT_TICK

# =========================
# WS Data Models
# =========================
@dataclass
class BestBA:
    bid: float = 0.0
    ask: float = 0.0
    bid_sz: float = 0.0
    ask_sz: float = 0.0
    src: str = ""
    ts_ms: int = 0

class OrderbookStore:
    def __init__(self):
        self.book_ba: Dict[str, BestBA] = {}
        self.pc_ba: Dict[str, BestBA] = {}
        self.has_book: Dict[str, bool] = {}
        self.updated = asyncio.Event()

    def _set(self, d: Dict[str, BestBA], token: str, best_bid: float, best_ask: float, ts_ms: int,
             bid_sz: float = 0.0, ask_sz: float = 0.0, src: str = ""):
        if best_ask is None or best_ask <= 0:
            return
        d[token] = BestBA(
            bid=float(best_bid or 0.0),
            ask=float(best_ask),
            bid_sz=float(bid_sz or 0.0),
            ask_sz=float(ask_sz or 0.0),
            ts_ms=int(ts_ms),
            src=str(src or ""),
        )
        self.updated.set()

    def update_best(self, token: str, best_bid: float, best_ask: float, ts_ms: int, bid_sz: float = 0.0, ask_sz: float = 0.0, src: str = ""):
        self._set(self.pc_ba, token, best_bid, best_ask, ts_ms, bid_sz, ask_sz, src=src or "price_change")

    def _parse_level(self, lv: Any) -> Tuple[Optional[float], Optional[float]]:
        if isinstance(lv, dict):
            return safe_float(lv.get("price")), safe_float(lv.get("size"))
        if isinstance(lv, (list, tuple)) and len(lv) >= 2:
            return safe_float(lv[0]), safe_float(lv[1])
        return None, None

    def update_from_ws(self, token: str, bids: List[Any], asks: List[Any], ts_ms: int, src: str = "book"):
        best_bid = 0.0
        best_bid_sz = 0.0
        for lv in (bids or [])[:10]:
            p, s = self._parse_level(lv)
            if p is None or s is None:
                continue
            if p <= 0 or s <= 0:
                continue
            if p > best_bid:
                best_bid = p
                best_bid_sz = s

        best_ask = None
        best_ask_sz = 0.0
        for lv in (asks or [])[:10]:
            p, s = self._parse_level(lv)
            if p is None or s is None:
                continue
            if p <= 0 or s <= 0:
                continue
            if best_ask is None or p < best_ask:
                best_ask = p
                best_ask_sz = s

        if best_ask is None:
            return

        self._set(self.book_ba, token, best_bid, best_ask, ts_ms, best_bid_sz, best_ask_sz, src=src)
        self.has_book[str(token)] = True

    def get(self, token: str) -> Optional[BestBA]:
        token = str(token)
        now_ms = int(time.time() * 1000)

        def _valid(x: Optional[BestBA]) -> bool:
            if not x:
                return False
            return (x.bid > 0) and (x.ask > 0) and (x.ask >= x.bid) and (x.ask <= MAX_PRICE + 1e-9)

        def _stale(x: Optional[BestBA]) -> bool:
            if not x:
                return True
            return (now_ms - int(x.ts_ms)) > int(OB_STALE_MS)

        b = self.book_ba.get(token)
        p = self.pc_ba.get(token)

        if REQUIRE_BOOK_SNAPSHOT and (not self.has_book.get(token, False)):
            return None

        if _valid(b) and (not _stale(b)) and (not (b.bid <= 0.11 and b.ask >= 0.89)):
            return b
        if _valid(p) and (not _stale(p)) and (not (p.bid <= 0.11 and p.ask >= 0.89)):
            return p

        if _valid(b) and (not _stale(b)):
            return b
        if _valid(p) and (not _stale(p)):
            return p

        if _valid(b):
            return b
        if _valid(p):
            return p
        return None

class PriceFeed:
    def __init__(self):
        self.mid: Dict[str, Tuple[float, int, str]] = {}
        self.updated = asyncio.Event()

    def update(self, symbol: str, mid: float, ts_ms: int, source: str):
        cur = self.mid.get(symbol)
        if (cur is None) or (ts_ms >= cur[1]):
            self.mid[symbol] = (float(mid), int(ts_ms), source)
            self.updated.set()

    def best(self, symbol: str) -> Optional[Tuple[float, int, str]]:
        return self.mid.get(symbol)

# =========================
# 概率模型：波动率估计
# =========================
class VolEstimator:
    def __init__(self, window_sec: int = 120, min_samples: int = 30):
        self.window_sec = int(window_sec)
        self.min_samples = int(min_samples)
        self.samples: deque = deque()

    def reset(self):
        self.samples.clear()

    def push(self, ts_sec: int, mid: float):
        if mid is None or mid <= 0:
            return
        ts_sec = int(ts_sec)
        if self.samples and self.samples[-1][0] == ts_sec:
            self.samples[-1] = (ts_sec, float(mid))
        else:
            self.samples.append((ts_sec, float(mid)))

        cutoff = ts_sec - self.window_sec
        while self.samples and self.samples[0][0] < cutoff:
            self.samples.popleft()

    def sigma_per_s(self) -> float:
        if len(self.samples) < self.min_samples:
            return DEFAULT_SIGMA_PER_S
        rets: List[float] = []
        prev = None
        prev_ts = None
        for ts, px in self.samples:
            if prev is None:
                prev, prev_ts = px, ts
                continue
            if px <= 0 or prev <= 0:
                prev, prev_ts = px, ts
                continue
            dt = max(1, ts - prev_ts)
            r = math.log(px / prev) / math.sqrt(dt)
            rets.append(r)
            prev, prev_ts = px, ts
        if len(rets) < self.min_samples - 1:
            return DEFAULT_SIGMA_PER_S
        mean = sum(rets) / len(rets)
        var = sum((x - mean) ** 2 for x in rets) / max(1, (len(rets) - 1))
        sig = math.sqrt(var)
        return max(sig, MIN_SIGMA_PER_S)

# =========================
# State
# =========================
DONE_STATUSES = {"filled", "canceled", "cancelled", "expired", "done", "closed", "complete", "completed", "rejected", "failed"}

@dataclass
class LiveOrder:
    token: str
    price: float
    shares: float
    created_ts: int
    last_update_ts: int
    order_id: Optional[str] = None
    filled: float = 0.0
    status: str = "open"
    last_reconcile_ts: int = 0
    def remaining(self) -> float:
        return max(0.0, self.shares - self.filled)

@dataclass
class BotState:
    spent_est: float = 0.0
    open_orders: Dict[str, LiveOrder] = field(default_factory=dict)
    filled_total: Dict[str, float] = field(default_factory=dict)
    filled_cost_total: Dict[str, float] = field(default_factory=dict)

    # WS 账本（只统计 BUY fills，口径与 filled_total 一致）
    ws_filled_total: Dict[str, float] = field(default_factory=dict)
    ws_filled_cost_total: Dict[str, float] = field(default_factory=dict)

    def reserved_open(self) -> float:
        return sum(o.remaining() * o.price for o in self.open_orders.values())
    def total_deployed(self) -> float:
        return self.spent_est + self.reserved_open()

    def filled(self, token: str) -> float:
        return float(self.filled_total.get(token, 0.0))
    def filled_int(self, token: str) -> int:
        return int(round(float(self.filled_total.get(token, 0.0))))
    def filled_cost(self, token: str) -> float:
        return float(self.filled_cost_total.get(token, 0.0))
    def avg_cost(self, token: str) -> float:
        sh = self.filled(token)
        if sh <= 1e-12:
            return 0.0
        return self.filled_cost(token) / sh

    def add_filled(self, token: str, delta_shares: float, delta_cost: float):
        self.filled_total[token] = self.filled(token) + float(delta_shares)
        self.filled_cost_total[token] = self.filled_cost(token) + float(delta_cost)

    def ws_add_buy_filled(self, token: str, delta_shares: float, delta_cost: float):
        self.ws_filled_total[token] = float(self.ws_filled_total.get(token, 0.0)) + float(delta_shares)
        self.ws_filled_cost_total[token] = float(self.ws_filled_cost_total.get(token, 0.0)) + float(delta_cost)

# =========================
# CheapDetector
# =========================
class CheapDetector:
    def __init__(self, window: int = 120):
        self.window = window
        self.ask_hist: Dict[str, deque] = {}
        self.last_trigger_ts: Dict[str, float] = {}

    def push(self, token: str, ask: float):
        q = self.ask_hist.get(token)
        if q is None:
            q = deque(maxlen=self.window)
            self.ask_hist[token] = q
        q.append(float(ask))

    def _stats(self, arr: List[float]) -> Tuple[float, float, float]:
        mean = sum(arr) / len(arr)
        var = sum((x - mean) ** 2 for x in arr) / max(1, (len(arr) - 1))
        std = math.sqrt(var) if var > 0 else 0.0
        med = sorted(arr)[len(arr) // 2]
        return mean, std, med

    def score(self, token: str, ask: float) -> Tuple[bool, float, str]:
        q = self.ask_hist.get(token)
        if not q or len(q) < CHEAP_MIN_SAMPLES:
            return (False, 0.0, "样本不足")

        arr = list(q)
        mean, std, med = self._stats(arr)

        z = 0.0
        z_ok = False
        if std > 1e-9:
            z = (ask - mean) / std
            if ask < mean - CHEAP_Z * std:
                z_ok = True

        drop = 0.0
        drop_ok = False
        if med > 1e-9:
            drop = (med - ask) / med
            if drop >= CHEAP_MIN_DROP_PCT:
                drop_ok = True

        if not (z_ok or drop_ok):
            return (False, 0.0, "未达到便宜阈值")

        nowf = time.time()
        last = self.last_trigger_ts.get(token, 0.0)
        if nowf - last < CHEAP_TRIGGER_COOLDOWN_SEC:
            return (False, 0.0, "触发冷却中")

        score = 0.0
        if std > 1e-9:
            score += z
        score += -10.0 * drop

        reason = []
        if z_ok:
            reason.append(f"z={z:.2f}（ask<{mean:.3f}-{CHEAP_Z}*{std:.3f}）")
        if drop_ok:
            reason.append(f"跌幅={drop*100:.1f}%（相对med={med:.3f}）")
        return (True, float(score), " & ".join(reason))

    def _hist(self, token: str) -> List[float]:
        q = self.ask_hist.get(token)
        if not q:
            return []
        return list(q)

    def prob_leq(self, token: str, threshold: float, min_samples: int = CHEAP_MIN_SAMPLES) -> float:
        arr = self._hist(token)
        if len(arr) < int(min_samples):
            return 0.0
        thr = float(threshold)
        hit = sum(1 for x in arr if float(x) <= thr + 1e-12)
        return float(hit) / float(len(arr))

    def mark_triggered(self, token: str):
        self.last_trigger_ts[token] = time.time()

# =========================
# Bot
# =========================
class CompleteSetMakerBotWS:
    def __init__(self):
        self.state = BotState()
        self.tick_cache = TickCache()
        self.markets: List[MarketInfo] = []

        self.stop_requested = False
        self.orderbooks = OrderbookStore()
        self.prices = PriceFeed()

        self.cheap = CheapDetector(window=CHEAP_WINDOW)

        self.last_post_ts_by_token: Dict[str, float] = {}
        self._last_log_ts: Dict[str, float] = {}
        self.first_leg: Dict[Tuple[str, str], Dict[str, Any]] = {}
        self.token_to_pair: Dict[str, Tuple[str, str]] = {}

        self.pair_to_slug: Dict[Tuple[str, str], str] = {}
        self.pair_to_market: Dict[Tuple[str, str], MarketInfo] = {}

        self.market_done: set[str] = set()
        self._bootstrapped: bool = False

        self.round_start_mid: Dict[str, float] = {}
        self.vol: Dict[str, VolEstimator] = {}

        self.mode = "DRY_RUN" if DRY_RUN else "LIVE"

        self.log = log
        self.clob = None

        # ✅ 缓存 api_creds 给 user WS
        self.api_creds: Optional[Dict[str, str]] = None
        self.user_ws_online: bool = False

        if not DRY_RUN:
            self._init_live_client()

        self._last_decision_ts_by_slug: Dict[str, float] = {}
        self._last_scalein_ts_by_slug: Dict[str, float] = {}
        self._last_dir_ts_by_slug: Dict[str, float] = {}
        self._last_ws_compare_ts: float = 0.0

        self._rest_book_last: Dict[str, float] = {}

    def on_new_markets(self, markets: List[MarketInfo]):
        self.markets = markets
        self.update_token_pair_map()
        for mm in markets:
            if mm.underlying not in self.vol:
                self.vol[mm.underlying] = VolEstimator(window_sec=VOL_WINDOW_SEC, min_samples=VOL_MIN_SAMPLES)
            self.vol[mm.underlying].reset()
            self.round_start_mid.pop(mm.underlying, None)

    def update_token_pair_map(self):
        m: Dict[str, Tuple[str, str]] = {}
        self.pair_to_slug.clear()
        self.pair_to_market.clear()
        for mm in self.markets:
            up = str(mm.up_token)
            dn = str(mm.down_token)
            m[up] = (up, dn)
            m[dn] = (up, dn)
            pair = (up, dn)
            self.pair_to_slug[pair] = mm.slug
            self.pair_to_market[pair] = mm
        self.token_to_pair = m

    # ---------- LIVE ----------
    def _init_live_client(self):
        if ClobClient is None:
            raise RuntimeError("py-clob-client 未安装：pip install py-clob-client")
        if not POLY_PRIVATE_KEY:
            raise RuntimeError("请设置环境变量 POLY_PRIVATE_KEY（不要硬编码）")
        if not POLY_FUNDER:
            raise RuntimeError("请设置环境变量 POLY_FUNDER")

        self.clob = ClobClient(
            POLY_HOST,
            key=POLY_PRIVATE_KEY,
            chain_id=POLY_CHAIN_ID,
            signature_type=POLY_SIGNATURE_TYPE,
            funder=POLY_FUNDER,
        )

        creds = self.clob.create_or_derive_api_creds()
        self.clob.set_api_creds(creds)

        def _cget(obj: Any, key: str) -> Optional[str]:
            if obj is None:
                return None
            if isinstance(obj, dict):
                v = obj.get(key)
                return str(v) if v is not None else None
            v = getattr(obj, key, None)
            if v is None and key.lower() != key:
                v = getattr(obj, key.lower(), None)
            if v is None and "_" in key:
                v = getattr(obj, key.replace("_", ""), None)
            return str(v) if v is not None else None

        api_key = _cget(creds, "apiKey") or _cget(creds, "api_key") or _cget(creds, "key")
        secret = _cget(creds, "secret")
        passphrase = _cget(creds, "passphrase")

        self.api_creds = {"apiKey": api_key or "", "secret": secret or "", "passphrase": passphrase or ""}

        log.info(f"[LIVE] 已初始化 CLOB 客户端（signature_type={POLY_SIGNATURE_TYPE} funder={POLY_FUNDER[:6]}…）")

    def request_stop(self, reason: str):
        if not self.stop_requested:
            log.info(f"[停止] 请求停止：{reason}")
        self.stop_requested = True

    async def live_get_order(self, order_id: str) -> Optional[Dict[str, Any]]:
        if not self.clob or not order_id:
            return None
        try:
            return await asyncio.to_thread(self.clob.get_order, order_id)
        except Exception as e:
            log.info(f"[LIVE] 查询订单失败 id={order_id[:10]}… | {e}")
            return None

    async def live_cancel(self, order_id: Optional[str]):
        if not order_id or not self.clob or DRY_RUN:
            return
        if not LIVE_CONFIRM:
            return
        try:
            await asyncio.to_thread(self.clob.cancel, order_id)
        except Exception as e:
            log.info(f"[LIVE] 撤单失败 id={order_id[:10]}… | {e}")

    async def cancel_all_live_orders(self, reason: str = "shutdown"):
        if DRY_RUN or (not self.clob) or (not LIVE_CONFIRM) or (not CANCEL_OPEN_ORDERS_ON_EXIT):
            return
        for order_key, o in list(self.state.open_orders.items()):
            await self.cancel_order_safely(order_key, o, reason=reason)
        self.state.open_orders.clear()

    async def live_post_limit_buy(self, token: str, price: float, shares: float) -> Optional[str]:
        if not self.clob or DRY_RUN:
            return None
        if not LIVE_CONFIRM:
            log.info("[LIVE] 已拦截：LIVE_CONFIRM=False（不会真实下单）")
            return None
        try:
            def _post():
                try:
                    args = OrderArgs(token_id=token, price=float(price), size=float(shares), side=BUY, negrisk=POLY_NEGRISK)
                except TypeError:
                    args = OrderArgs(token_id=token, price=float(price), size=float(shares), side=BUY)
                signed = self.clob.create_order(args)
                return self.clob.post_order(signed, OrderType.GTC)

            resp = await asyncio.to_thread(_post)
            if isinstance(resp, dict):
                return (
                    resp.get("orderID") or resp.get("id") or resp.get("order_id") or
                    resp.get("orderHash") or resp.get("order_hash")
                )
            return None
        except Exception as e:
            log.info(f"[LIVE] 下单失败 token={token} | {e}")
            return None

    def _parse_status(self, info: Dict[str, Any]) -> str:
        s = (
            info.get("status") or info.get("state") or info.get("order_status") or
            info.get("orderStatus") or info.get("result") or "open"
        )
        return str(s).lower()

    def _normalize_status(self, raw_status: str) -> str:
        s = (raw_status or "").lower().strip()
        if s in DONE_STATUSES:
            return "done"
        return "open"

    def _parse_filled(self, info: Dict[str, Any]) -> float:
        if not isinstance(info, dict):
            return 0.0

        keys = [
            "size_matched", "sizeMatched", "matched_size", "matchedSize",
            "filled_size", "filledSize", "size_filled", "sizeFilled",
            "filled", "filled_amount", "filledAmount",
            "executed_size", "executedSize", "size_executed", "sizeExecuted",
            "sizeMatchedInQuote", "size_matched_in_quote",
        ]

        for k in keys:
            v = safe_float(info.get(k))
            if v is not None:
                return float(v)

        for outer in ("data", "order", "result"):
            sub = info.get(outer)
            if isinstance(sub, dict):
                for k in keys:
                    v = safe_float(sub.get(k))
                    if v is not None:
                        return float(v)

        for lk in ("fills", "matches", "trades"):
            arr = info.get(lk)
            if isinstance(arr, list) and arr:
                total = 0.0
                for it in arr:
                    if not isinstance(it, dict):
                        continue
                    sz = safe_float(it.get("size") or it.get("amount") or it.get("qty") or it.get("filled") or it.get("filledSize"))
                    if sz:
                        total += float(sz)
                if total > 0:
                    return float(total)

        return 0.0

    def _order_effectively_done(self, o: LiveOrder) -> bool:
        return (o.status == "done") or (o.remaining() <= DONE_EPS_SHARES) or (o.filled >= o.shares - DONE_EPS_SHARES)

    def _update_first_leg_on_fill(self, token: str):
        pair = self.token_to_pair.get(str(token))
        if not pair:
            return
        up_token, down_token = pair
        pk = (str(up_token), str(down_token))

        up_sh = self.state.filled_int(str(up_token))
        dn_sh = self.state.filled_int(str(down_token))
        gap = up_sh - dn_sh

        keep_tt = None
        keep_use_taker = None
        old = self.first_leg.get(pk)
        if isinstance(old, dict):
            if "target_total" in old:
                keep_tt = old.get("target_total")
            if "second_leg_use_taker" in old:
                keep_use_taker = old.get("second_leg_use_taker")

        if gap == 0:
            self.first_leg.pop(pk, None)
            return

        side = "UP" if gap > 0 else "DOWN"
        rec = {"side": side, "ts": now_ts(), "shares": int(abs(gap))}
        if keep_tt is not None:
            rec["target_total"] = float(keep_tt)
        if keep_use_taker is not None:
            rec["second_leg_use_taker"] = bool(keep_use_taker)
        self.first_leg[pk] = rec

    async def _sync_fill_from_order_info(self, o: LiveOrder, info: Dict[str, Any], tag: str = "sync") -> Tuple[str, float]:
        status = self._normalize_status(self._parse_status(info))
        filled = self._parse_filled(info)

        if filled > o.filled + 1e-9:
            delta = filled - o.filled
            avg_px = safe_float(info.get("average_price") or info.get("avg_price") or info.get("avgPrice") or info.get("averagePrice"))
            if avg_px is None:
                avg_px = float(o.price)
            delta_cost = float(avg_px) * float(delta)

            token = str(o.token)
            self.state.add_filled(token, delta, delta_cost)
            self.state.spent_est += float(delta_cost)

            o.filled = filled
            self._update_first_leg_on_fill(token)

            log.info(
                f"[成交-{tag}] token={token} 新增成交={delta:.0f} 股，估算成本={fmt_money(delta_cost)}，"
                f"累计成交={self.state.filled_int(token)} 股，均价={fmt_px(self.state.avg_cost(token))}"
            )

        o.status = status
        return status, filled

    async def cancel_order_safely(self, order_key: str, o: LiveOrder, reason: str = "cancel"):
        if DRY_RUN or (not self.clob) or (not LIVE_CONFIRM):
            self.state.open_orders.pop(order_key, None)
            return

        if not o.order_id:
            self.state.open_orders.pop(order_key, None)
            return

        info0 = await self.live_get_order(o.order_id)
        if info0:
            st0, f0 = await self._sync_fill_from_order_info(o, info0, tag=f"{reason}-pre")
            if st0 == "done" or f0 >= o.shares - DONE_EPS_SHARES:
                self.state.open_orders.pop(order_key, None)
                return

        await self.live_cancel(o.order_id)

        for _ in range(3):
            info1 = await self.live_get_order(o.order_id)
            if not info1:
                break
            st1, _ = await self._sync_fill_from_order_info(o, info1, tag=f"{reason}-post")
            if st1 == "done":
                break
            await asyncio.sleep(0.25)

        self.state.open_orders.pop(order_key, None)

    async def reconcile_live_orders(self):
        if DRY_RUN or (not self.clob) or (not self.state.open_orders):
            return

        now = now_ts()
        for order_key, o in list(self.state.open_orders.items()):
            if not o.order_id:
                continue
            if o.last_reconcile_ts and (now - o.last_reconcile_ts) < RECONCILE_MIN_INTERVAL_SEC:
                continue
            o.last_reconcile_ts = now

            info = await self.live_get_order(o.order_id)
            if not info:
                continue

            await self._sync_fill_from_order_info(o, info, tag="poll")

            if self._order_effectively_done(o):
                self.state.open_orders.pop(order_key, None)

    async def _clob_get_trades_compat(self, **kwargs) -> Optional[Any]:
        if not self.clob:
            return None

        fn = self.clob.get_trades
        sig_params = None
        try:
            sig = inspect.signature(fn)
            sig_params = set(sig.parameters.keys())
        except Exception:
            sig_params = None

        async def _call_kw(kw: Dict[str, Any]) -> Optional[Any]:
            try:
                return await asyncio.to_thread(fn, **kw)
            except TypeError:
                return None
            except Exception as e:
                log.info(f"[BOOT] get_trades 调用异常：{e}")
                return None

        if sig_params is not None:
            pruned = {k: v for k, v in kwargs.items() if k in sig_params}
            if pruned:
                r = await _call_kw(pruned)
                if r is not None:
                    return r

        candidates = []
        if "token_id" in kwargs:
            for tk in ("token_id", "tokenId", "asset_id", "assetId", "token"):
                kw = dict(kwargs)
                kw[tk] = kw.pop("token_id")
                candidates.append(kw)

        addr = kwargs.get("address")
        if addr:
            for ak in ("maker_address", "makerAddress", "trader", "user", "user_address", "address", "wallet"):
                kw = dict(kwargs)
                kw[ak] = addr
                kw.pop("address", None)
                candidates.append(kw)

        candidates.append(dict(kwargs))
        for kw in candidates:
            r = await _call_kw(kw)
            if r is not None:
                return r
        return None

    async def _bootstrap_fetch_trades_for_token(self, token_id: str, start_ts: int, end_ts: int) -> List[Dict[str, Any]]:
        if DRY_RUN or (not self.clob) or (not POLY_FUNDER):
            return []
        res = await self._clob_get_trades_compat(token_id=str(token_id), address=POLY_FUNDER, limit=500)
        if res is None:
            res = await self._clob_get_trades_compat(token_id=str(token_id), limit=500)
        if res is None:
            return []

        trades = None
        if isinstance(res, dict):
            trades = res.get("trades") or res.get("data") or res.get("results")
        elif isinstance(res, list):
            trades = res
        if not trades:
            return []

        out: List[Dict[str, Any]] = []
        for t in trades:
            if not isinstance(t, dict):
                continue
            if not _trade_involves_addr(t, POLY_FUNDER):
                continue
            ts = _trade_ts_sec(t)
            if ts is None:
                continue
            if ts < start_ts or ts > end_ts:
                continue
            out.append(t)
        return out

    async def bootstrap_from_trades(self, markets: List[MarketInfo], force: bool = False) -> None:
        if self._bootstrapped and (not force):
            return
        self._bootstrapped = True

        if DRY_RUN or (not self.clob):
            return
        if not POLY_FUNDER:
            logging.warning("[BOOT] 未配置 POLY_FUNDER，跳过 bootstrap（可能会重启重复买）")
            return

        logging.info("[BOOT] 从历史成交回灌状态（防止重启重复买）…")
        hit = 0

        for mk in markets:
            start_ts = int(mk.start_ts)
            end_ts = int(mk.end_ts)

            up_tok = str(mk.up_token)
            dn_tok = str(mk.down_token)

            try:
                up_trades = await self._bootstrap_fetch_trades_for_token(up_tok, start_ts, end_ts)
                dn_trades = await self._bootstrap_fetch_trades_for_token(dn_tok, start_ts, end_ts)
            except Exception as e:
                logging.warning(f"[BOOT] {mk.slug} 回灌失败：{e}")
                continue

            if not up_trades and not dn_trades:
                continue

            up_sh = 0
            dn_sh = 0
            up_cost = 0.0
            dn_cost = 0.0

            def _accum(trades: List[Dict[str, Any]], token: str):
                nonlocal up_sh, dn_sh, up_cost, dn_cost
                for t in trades:
                    side = (t.get("side") or t.get("taker_side") or t.get("order_side") or "").upper()
                    if side and side != "BUY":
                        continue
                    try:
                        price = float(t.get("price") or t.get("p") or 0.0)
                        size = float(t.get("size") or t.get("amount") or t.get("qty") or 0.0)
                    except Exception:
                        continue
                    if price <= 0 or size <= 0:
                        continue
                    sh = int(round(size))
                    if sh <= 0:
                        continue
                    cost = price * float(sh)
                    if token == up_tok:
                        up_sh += sh
                        up_cost += cost
                    elif token == dn_tok:
                        dn_sh += sh
                        dn_cost += cost

            _accum(up_trades, up_tok)
            _accum(dn_trades, dn_tok)

            if up_sh == 0 and dn_sh == 0:
                continue

            if (force or (self.state.filled_total.get(up_tok, 0.0) == 0.0)) and up_sh >= 0:
                self.state.filled_total[up_tok] = float(up_sh)
                self.state.filled_cost_total[up_tok] = float(up_cost)
            if (force or (self.state.filled_total.get(dn_tok, 0.0) == 0.0)) and dn_sh >= 0:
                self.state.filled_total[dn_tok] = float(dn_sh)
                self.state.filled_cost_total[dn_tok] = float(dn_cost)

            self.state.ws_filled_total[up_tok] = float(self.state.filled_total.get(up_tok, 0.0))
            self.state.ws_filled_cost_total[up_tok] = float(self.state.filled_cost_total.get(up_tok, 0.0))
            self.state.ws_filled_total[dn_tok] = float(self.state.filled_total.get(dn_tok, 0.0))
            self.state.ws_filled_cost_total[dn_tok] = float(self.state.filled_cost_total.get(dn_tok, 0.0))

            pk = (up_tok, dn_tok)
            gap = up_sh - dn_sh
            if gap > 0:
                self.first_leg[pk] = {"side": "UP", "ts": now_ts(), "shares": int(abs(gap))}
            elif gap < 0:
                self.first_leg[pk] = {"side": "DOWN", "ts": now_ts(), "shares": int(abs(gap))}
            else:
                self.first_leg.pop(pk, None)

            if up_sh >= PAIR_SHARES and dn_sh >= PAIR_SHARES and gap == 0:
                self.market_done.add(mk.slug)

            hit += 1

        self.state.spent_est = float(sum(self.state.filled_cost_total.values()))
        if hit:
            logging.info(f"[BOOT] 回灌完成：命中市场={hit}｜spent≈{self.state.spent_est:.2f}｜done={len(self.market_done)}")
        else:
            logging.info("[BOOT] 回灌：本轮未发现成交（正常情况：新盘刚开始/本轮未交易）")

    # =========================
    # Layering：lots 精确分配
    # =========================
    async def upsert_layered_limit_buys(self, session: aiohttp.ClientSession, token: str, base_price: float, total_shares: int, note_cn: str) -> bool:
        tick = self.tick_cache.get(token)
        if tick is None:
            tick = await fetch_tick_size(session, token)
            self.tick_cache.set(token, tick)

        total_shares = int(total_shares)
        if total_shares <= 0:
            return False

        lots = max(1, total_shares // MIN_ORDER_SHARES)
        n_layers = min(NUM_LAYERS, lots)

        lots_per = lots // n_layers
        extra = lots % n_layers

        ok_any = False
        for i in range(n_layers):
            layer = f"L{i+1}"
            layer_lots = lots_per + (1 if i < extra else 0)
            shares = int(layer_lots * MIN_ORDER_SHARES)
            if shares <= 0:
                continue

            px = clamp(base_price, MIN_PRICE, MAX_PRICE)
            px = px - (i * LAYER_STEP_TICKS * tick)
            px = clamp(px, MIN_PRICE, MAX_PRICE)
            px = floor_to_tick(px, tick)

            ok = await self.upsert_limit_buy(session, token, px, shares, note_cn + f"｜layer={layer}", layer_key=layer)
            ok_any = ok_any or ok

        return ok_any

    def log_throttle(self, key: str, interval_sec: float, msg: str, level: int = logging.INFO):
        now = time.time()
        last = self._last_log_ts.get(key, 0.0)
        if now - last >= interval_sec:
            self._last_log_ts[key] = now
            log.log(level, msg)

    # =========================
    # REST /book 兜底
    # =========================
    async def rest_refresh_book_once(self, session: aiohttp.ClientSession, token: str, reason: str) -> bool:
        if not token:
            return False
        nowf = time.time()
        last = self._rest_book_last.get(token, 0.0)
        if nowf - last < REST_BOOK_COOLDOWN_SEC:
            return False
        self._rest_book_last[token] = nowf

        try:
            j = await http_get_json(session, f"{CLOB_API}/book", params={"token_id": token}, timeout=6.0)
            bids = j.get("bids") or j.get("buys") or []
            asks = j.get("asks") or j.get("sells") or []
            ts_ms = int(time.time() * 1000)

            best_bid = 0.0
            best_bid_sz = 0.0
            for lv in (bids or [])[:20]:
                p, s = self.orderbooks._parse_level(lv)
                if p is None or s is None or p <= 0 or s <= 0:
                    continue
                if p > best_bid:
                    best_bid, best_bid_sz = float(p), float(s)

            best_ask = None
            best_ask_sz = 0.0
            for lv in (asks or [])[:20]:
                p, s = self.orderbooks._parse_level(lv)
                if p is None or s is None or p <= 0 or s <= 0:
                    continue
                if best_ask is None or p < best_ask:
                    best_ask, best_ask_sz = float(p), float(s)

            if best_ask is None:
                self.log_throttle(
                    key=f"rest_book_nod:{token}",
                    interval_sec=1.0,
                    msg=f"[REST-BOOK] 无有效深度（空簿），不覆盖 token={str(token)[:10]}… 原因={reason}"
                )
                return False

            tmp = BestBA(bid=best_bid, ask=best_ask, bid_sz=best_bid_sz, ask_sz=best_ask_sz, ts_ms=ts_ms, src="rest_book")
            if self._invalid_quote(tmp) or self._placeholder_quote(tmp):
                self.log_throttle(
                    key=f"rest_book_bad:{token}",
                    interval_sec=1.0,
                    msg=f"[REST-BOOK] 返回占位/无效({fmt_px(tmp.bid)}/{fmt_px(tmp.ask)})，不覆盖 token={str(token)[:10]}… 原因={reason}"
                )
                return False

            self.orderbooks._set(self.orderbooks.book_ba, str(token), best_bid, best_ask, ts_ms, best_bid_sz, best_ask_sz, src="rest_book")
            self.orderbooks.has_book[str(token)] = True

            self.log_throttle(
                key=f"rest_book:{token}",
                interval_sec=0.8,
                msg=f"[REST-BOOK] 刷新成功 token={str(token)[:10]}… bid/ask={fmt_px(best_bid)}/{fmt_px(best_ask)} 原因={reason}"
            )
            return True

        except Exception as e:
            self.log_throttle(
                key=f"rest_book_err:{token}",
                interval_sec=1.0,
                msg=f"[REST-BOOK] 刷新失败 token={str(token)[:10]}… 原因={reason} | {e}"
            )
        return False

    def _invalid_quote(self, ba: BestBA) -> bool:
        return (ba.bid <= 0) or (ba.ask <= 0) or (ba.ask < ba.bid) or (ba.ask > MAX_PRICE + 1e-9)

    def _placeholder_quote(self, ba: BestBA) -> bool:
        return (ba.bid <= 0.11 and ba.ask >= 0.89)

    def _pc_vs_book_inconsistent(self, token: str) -> bool:
        token = str(token)
        b = self.orderbooks.book_ba.get(token)
        p = self.orderbooks.pc_ba.get(token)
        if not b or not p:
            return False

        now_ms = int(time.time() * 1000)
        def _stale(x: BestBA) -> bool:
            return (now_ms - int(x.ts_ms)) > int(OB_STALE_MS)

        if self._invalid_quote(b) or self._invalid_quote(p):
            return False
        if self._placeholder_quote(b) or self._placeholder_quote(p):
            return False
        if _stale(b) or _stale(p):
            return False

        da = abs(p.ask - b.ask)
        rel = da / max(1e-9, b.ask)
        return (da >= PC_BOOK_DIVERGE_ABS) or (rel >= PC_BOOK_DIVERGE_REL)

    # ---------- safe upsert ----------
    async def upsert_limit_buy(self, session: aiohttp.ClientSession, token: str, price: float, desired_shares: int, note_cn: str, layer_key: str = "L1") -> bool:
        if self.stop_requested:
            return False

        desired_shares = int(desired_shares)
        if desired_shares <= 0:
            return False
        if desired_shares < MIN_ORDER_SHARES:
            desired_shares = MIN_ORDER_SHARES
        if desired_shares % MIN_ORDER_SHARES != 0:
            desired_shares = int(math.ceil(desired_shares / MIN_ORDER_SHARES) * MIN_ORDER_SHARES)

        if ENABLE_LAYERING and layer_key == "L1" and desired_shares > MIN_ORDER_SHARES:
            return await self.upsert_layered_limit_buys(session, token, price, desired_shares, note_cn)

        order_key = f"{token}:{layer_key}"
        nowf = time.time()
        last_post = self.last_post_ts_by_token.get(order_key, 0.0)
        if (nowf - last_post) < PER_TOKEN_POST_COOLDOWN_SEC:
            return False

        tick = self.tick_cache.get(token)
        if tick is None:
            tick = await fetch_tick_size(session, token)
            self.tick_cache.set(token, tick)

        price = clamp(price, MIN_PRICE, MAX_PRICE)
        price = floor_to_tick(price, tick)
        price = clamp(price, MIN_PRICE, MAX_PRICE)

        shares = int(desired_shares)
        shares = max(shares, MIN_SHARES_PER_ORDER)
        if INTEGER_SHARES:
            shares = int(shares)

        current = self.state.total_deployed()
        this_notional = shares * price
        if current + this_notional > MAX_TOTAL_USD + 1e-9:
            remain = max(0.0, MAX_TOTAL_USD - current)
            if remain <= 0:
                return False
            shares2 = int(math.floor(remain / price))
            shares2 = (shares2 // MIN_ORDER_SHARES) * MIN_ORDER_SHARES
            if shares2 < MIN_SHARES_PER_ORDER:
                return False
            shares = shares2
            this_notional = shares * price

        existing = self.state.open_orders.get(order_key)
        now = now_ts()

        if existing and (existing.status == "done" or existing.remaining() <= DONE_EPS_SHARES):
            self.state.open_orders.pop(order_key, None)
            existing = None

        if existing and existing.filled > 1e-12 and existing.status == "open":
            return False

        is_replace = False
        if existing:
            last_ts = existing.last_update_ts or existing.created_ts
            if (now - last_ts) < MIN_REQUOTE_SEC:
                return False
            min_delta = float(MIN_REPRICE_DELTA_TICKS) * tick
            if abs(existing.price - price) < min_delta - 1e-12:
                return False
            is_replace = True
            await self.cancel_order_safely(order_key, existing, reason="reprice")

        if DRY_RUN:
            self.state.open_orders[order_key] = LiveOrder(
                token=token, price=price, shares=float(shares),
                created_ts=now, last_update_ts=now,
                order_id="dryrun", filled=0.0, status="open", last_reconcile_ts=0
            )
            self.last_post_ts_by_token[order_key] = nowf
            action = "改价" if is_replace else "新挂"
            log.info(f"[下单-模拟] {note_cn}｜{action} 买入 {shares} 股 @ {fmt_px(price)}｜占用≈{fmt_money(this_notional)}")
            return True

        if not LIVE_CONFIRM:
            log.info("[LIVE] 已拦截：LIVE_CONFIRM=False（不会真实下单）")
            return False

        order_id = await self.live_post_limit_buy(token, price, float(shares))
        if not order_id:
            return False

        self.state.open_orders[order_key] = LiveOrder(
            token=token, price=price, shares=float(shares),
            created_ts=now, last_update_ts=now,
            order_id=order_id, filled=0.0, status="open", last_reconcile_ts=0
        )
        self.last_post_ts_by_token[order_key] = nowf
        action = "改价" if is_replace else "新挂"
        log.info(f"[下单] {note_cn}｜{action} 买入 {shares} 股 @ {fmt_px(price)}｜order_id={order_id[:10]}…｜占用≈{fmt_money(this_notional)}")
        return True

    # ---------- exposure helpers ----------
    def hedge_gap(self, up_token: str, down_token: str) -> int:
        return self.state.filled_int(up_token) - self.state.filled_int(down_token)

    def open_remaining_int(self, token_id: str) -> int:
        rem = 0.0
        for o in self.state.open_orders.values():
            if str(o.token) != str(token_id):
                continue
            if str(o.status) != "open":
                continue
            r = max(0.0, float(o.shares) - float(o.filled or 0.0))
            rem += r
        return int(round(rem))

    def committed_int(self, token_id: str) -> int:
        return int(self.state.filled_int(token_id) + self.open_remaining_int(token_id))

    def hedge_gap_committed(self, up_token: str, down_token: str) -> int:
        return self.committed_int(up_token) - self.committed_int(down_token)

    def _state_line(self, m: Optional[MarketInfo] = None) -> str:
        msg = (
            f"[状态] 已花费≈{fmt_money(self.state.spent_est)}｜"
            f"挂单占用≈{fmt_money(self.state.reserved_open())}｜"
            f"总占用≈{fmt_money(self.state.total_deployed())}/{fmt_money(MAX_TOTAL_USD)}｜"
            f"挂单数={len(self.state.open_orders)}"
        )
        if m:
            gap = self.hedge_gap(m.up_token, m.down_token)
            msg += f"｜裸露gap(UP-DOWN)={gap:.0f}｜UP均价={fmt_px(self.state.avg_cost(m.up_token))}｜DOWN均价={fmt_px(self.state.avg_cost(m.down_token))}"
        return msg

    # =========================
    # 概率估计
    # =========================
    def estimate_p_up(self, m: MarketInfo) -> Tuple[float, str]:
        sym = m.underlying
        cur = self.prices.best(sym)
        if not cur:
            return 0.5, "spot=NA"
        mid, ts_ms, src = cur
        if mid <= 0:
            return 0.5, "spot<=0"
        ts_sec = int(ts_ms // 1000)

        ve = self.vol.get(sym)
        if ve is None:
            ve = VolEstimator(window_sec=VOL_WINDOW_SEC, min_samples=VOL_MIN_SAMPLES)
            self.vol[sym] = ve
        ve.push(ts_sec, mid)

        if sym not in self.round_start_mid:
            self.round_start_mid[sym] = float(mid)

        s0 = float(self.round_start_mid[sym])
        sn = float(mid)

        trem = max(0, m.end_ts - now_ts())
        if trem <= 0:
            return (1.0 if sn > s0 else 0.0), f"trem=0 s0={s0:.2f} sn={sn:.2f}"

        ln_ratio = math.log(sn / s0) if (sn > 0 and s0 > 0) else 0.0
        sigma = ve.sigma_per_s()
        denom = max(MIN_SIGMA_PER_S, sigma * math.sqrt(float(trem)))
        z = ln_ratio / denom
        p_up = clamp(0.5 * (1.0 + math.erf(z / math.sqrt(2.0))), 0.001, 0.999)

        return p_up, f"s0={s0:.2f} sn={sn:.2f} trem={trem}s sig={sigma:.6f} z={z:.2f} src={src}"

    # =========================
    # ✅ 末段追方向：统一入口（可从空仓/轻裸露开始）
    # =========================
    async def _try_last_stage_direction(
        self,
        session: aiohttp.ClientSession,
        m: MarketInfo,
        p_up: float,
        trem: int,
        up: BestBA,
        dn: BestBA,
        up_target: float,
        dn_target: float,
        up_tick: float,
        dn_tick: float,
        open_up_orders: List[Tuple[str, LiveOrder]],
        open_dn_orders: List[Tuple[str, LiveOrder]],
        gap_filled: int,
        price_info: str,
        p_detail: str,
    ) -> bool:
        if not LAST_STAGE_DIR_ENABLE:
            return False
        if trem > LAST_STAGE_SEC:
            return False

        # 冷却
        noww = now_ts()
        last_dir = float(self._last_dir_ts_by_slug.get(m.slug, 0.0))
        if noww - last_dir < float(LAST_STAGE_DIR_COOLDOWN_SEC):
            return False

        # 强方向判定
        side: Optional[str] = None
        if float(p_up) >= float(STRONG_DIR_P):
            side = "UP"
        elif float(p_up) <= float(1.0 - STRONG_DIR_P):
            side = "DOWN"
        else:
            return False

        # 不与“反向裸露”对抗
        if gap_filled != 0:
            if side == "UP" and gap_filled < 0:
                return False
            if side == "DOWN" and gap_filled > 0:
                return False
            if abs(int(gap_filled)) >= int(MAX_NAKED_GAP_SHARES):
                return False

        # 仍然要求 askSum < 1（你最初要求“确保 up+down<1 再追方向”）
        pair_sum_asks = float(up.ask + dn.ask)
        if pair_sum_asks >= float(LAST_STAGE_DIR_REQUIRE_PAIRSUM_LT) - 1e-12:
            self.log_throttle(
                key=f"dir_pairsum:{m.slug}",
                interval_sec=1.0,
                msg=f"[末段追方向] 等待：pairAskSum={pair_sum_asks:.4f} ≥ {float(LAST_STAGE_DIR_REQUIRE_PAIRSUM_LT):.4f}｜{m.slug}｜{price_info}"
            )
            return False

        # 选择方向单参数
        if side == "UP":
            if open_up_orders:
                return False
            token = m.up_token
            tick = up_tick
            px_raw = up.ask if LAST_STAGE_DIR_USE_TAKER else up_target
            other_ask = dn.ask
            fair = float(p_up)
        else:
            if open_dn_orders:
                return False
            token = m.down_token
            tick = dn_tick
            px_raw = dn.ask if LAST_STAGE_DIR_USE_TAKER else dn_target
            other_ask = up.ask
            fair = float(1.0 - p_up)

        if px_raw is None or px_raw <= 0:
            return False

        # 低估过滤
        if DIR_VALUE_FILTER_ENABLE:
            if float(px_raw) > float(fair - DIR_VALUE_MARGIN) + 1e-12:
                self.log_throttle(
                    key=f"dir_value_fail:{m.slug}:{side}",
                    interval_sec=1.0,
                    msg=f"[末段追方向] 跳过：{side} ask={fmt_px(px_raw)} > fair({fair:.3f})-m({DIR_VALUE_MARGIN:.3f})={fmt_px(fair - DIR_VALUE_MARGIN)}｜{m.slug}｜{price_info}"
                )
                return False

        # 不追太贵
        if float(px_raw) > float(STOPLOSS_MAX_PRICE) + 1e-12:
            self.log_throttle(
                key=f"dir_px_high:{m.slug}:{side}",
                interval_sec=1.0,
                msg=f"[末段追方向] 跳过：{side} ask={fmt_px(px_raw)} > {fmt_px(STOPLOSS_MAX_PRICE)}｜{m.slug}｜{price_info}"
            )
            return False

        # 仍然要求“可补齐(sum<1)”时，做额外校验（通常与 pairSum<1 等价）
        if LAST_STAGE_DIR_REQUIRE_SUM and STRICT_COMPLETESET_SUM:
            worst_sum = float(px_raw + other_ask)
            if worst_sum >= (1.0 - STRICT_SUM_EPS):
                self.log_throttle(
                    key=f"dir_sum_fail:{m.slug}:{side}",
                    interval_sec=1.0,
                    msg=f"[末段追方向] 跳过：sum约束失败 {side}px={fmt_px(px_raw)} + other_ask={fmt_px(other_ask)} = {worst_sum:.4f} ≥ 1｜{m.slug}｜{price_info}"
                )
                return False

        # 动态预算（越强/越接近收盘越敢）
        certainty = max(float(p_up), float(1.0 - p_up))
        strength = clamp((certainty - float(STRONG_DIR_P)) / max(1e-9, (1.0 - float(STRONG_DIR_P))), 0.0, 1.0)
        t_factor = 0.0
        if float(LAST_STAGE_SEC) > 0:
            t_factor = clamp((float(LAST_STAGE_SEC) - float(trem)) / float(LAST_STAGE_SEC), 0.0, 1.0)

        usd_budget = float(LAST_STAGE_DIR_MAX_USD) * (1.0 + 1.5 * strength + 1.0 * t_factor)
        usd_budget = min(usd_budget, float(LAST_STAGE_DIR_MAX_USD) * float(LAST_STAGE_DIR_USD_MULT_MAX))
        usd_budget = min(usd_budget, max(0.0, float(MAX_TOTAL_USD) - float(self.state.total_deployed())))

        max_by_usd = int(math.floor(float(usd_budget) / max(float(px_raw), MIN_PRICE)))
        want = int(min(int(LAST_STAGE_DIR_MAX_EXTRA_SHARES), int(max_by_usd)))

        # 裸露上限：只在 MAX_NAKED_GAP_SHARES 内加方向（否则就会被你自己的补齐/对冲逻辑抵消）
        remaining_naked = int(MAX_NAKED_GAP_SHARES) - abs(int(gap_filled))
        want = min(want, remaining_naked)

        want = (want // MIN_ORDER_SHARES) * MIN_ORDER_SHARES
        if want < MIN_SHARES_PER_ORDER:
            self.log_throttle(
                key=f"dir_budget:{m.slug}:{side}",
                interval_sec=1.0,
                msg=f"[末段追方向] 预算/裸露上限不足：usd≈{fmt_money(usd_budget)} px≈{fmt_px(px_raw)} -> want={want}（<MIN）｜gap={gap_filled:+d}/{MAX_NAKED_GAP_SHARES}｜{m.slug}"
            )
            return False

        px = clamp(floor_to_tick(float(px_raw), tick), MIN_PRICE, MAX_PRICE)
        ok = await self.upsert_limit_buy(
            session, token, px, want,
            note_cn=f"[末段追方向] {side} P_up={p_up:.3f} trem={trem}s (askSum<{float(LAST_STAGE_DIR_REQUIRE_PAIRSUM_LT):.2f})",
            layer_key="DIR"
        )
        if ok:
            self._last_dir_ts_by_slug[m.slug] = float(noww)
            log.info(f"[末段追方向] {m.slug}｜买{side} {want}股 @ {fmt_px(px)}｜P_up={p_up:.3f} trem={trem}s｜pairAskSum={pair_sum_asks:.4f}｜{price_info}｜{p_detail}")
            log.info(self._state_line(m))
        return ok

    # =========================
    # 核心策略
    # =========================
    async def try_place_complete_set(self, session: aiohttp.ClientSession, m: MarketInfo):
        if self.stop_requested:
            return

        tnow = time.time()
        last = self._last_decision_ts_by_slug.get(m.slug, 0.0)
        if tnow - last < DECISION_MIN_INTERVAL_SEC:
            return
        self._last_decision_ts_by_slug[m.slug] = tnow

        market_key = m.slug
        p_up, p_detail = self.estimate_p_up(m)
        p_dn = 1.0 - p_up
        trem = max(0, m.end_ts - now_ts())
        is_last_stage = trem <= LAST_STAGE_SEC

        price_info = f"现货=未知 P_up={p_up:.3f} trem={trem}s"
        p = self.prices.best(m.underlying)
        if p:
            mid_px, ts_ms, source = p
            age_ms = int(time.time() * 1000) - ts_ms
            price_info = f"现货={mid_px:.2f}（{source}, 延迟≈{age_ms}ms） P_up={p_up:.3f} trem={trem}s"

        if self._pc_vs_book_inconsistent(str(m.up_token)):
            await self.rest_refresh_book_once(session, str(m.up_token), reason="pc_vs_book_inconsistent")
        if self._pc_vs_book_inconsistent(str(m.down_token)):
            await self.rest_refresh_book_once(session, str(m.down_token), reason="pc_vs_book_inconsistent")

        up = self.orderbooks.get(m.up_token)
        dn = self.orderbooks.get(m.down_token)
        if not up or not dn:
            return

        self.cheap.push(m.up_token, up.ask)
        self.cheap.push(m.down_token, dn.ask)

        gap_filled = self.hedge_gap(m.up_token, m.down_token)
        gap_committed = self.hedge_gap_committed(m.up_token, m.down_token)
        hedging_mode = (gap_filled != 0)

        up_pos = self.state.filled_int(m.up_token)
        dn_pos = self.state.filled_int(m.down_token)
        up_open_rem = self.open_remaining_int(m.up_token)
        dn_open_rem = self.open_remaining_int(m.down_token)
        gap = gap_filled

        strong_against_up = (gap > 0) and (p_up <= (1.0 - STRONG_DIR_P))
        strong_against_dn = (gap < 0) and (p_up >= STRONG_DIR_P)
        stoploss_mode = (gap != 0) and (is_last_stage or strong_against_up or strong_against_dn)

        up_spread = up.ask - up.bid
        dn_spread = dn.ask - dn.bid

        if self._invalid_quote(up) or self._invalid_quote(dn):
            if hedging_mode:
                await self.rest_refresh_book_once(session, str(m.up_token), reason="invalid_quote_hedge")
                await self.rest_refresh_book_once(session, str(m.down_token), reason="invalid_quote_hedge")
                up = self.orderbooks.get(m.up_token)
                dn = self.orderbooks.get(m.down_token)
                if not up or not dn:
                    return
                if self._invalid_quote(up) or self._invalid_quote(dn):
                    self.log_throttle(
                        key=f"invalid:{m.slug}",
                        interval_sec=1.2,
                        msg=f"[跳过] 报价无效｜{m.slug}｜UP {fmt_px(up.bid)}/{fmt_px(up.ask)}｜DOWN {fmt_px(dn.bid)}/{fmt_px(dn.ask)}｜{price_info}"
                    )
                    return
            else:
                self.log_throttle(
                    key=f"invalid:{m.slug}",
                    interval_sec=1.2,
                    msg=f"[跳过] 报价无效｜{m.slug}｜UP {fmt_px(up.bid)}/{fmt_px(up.ask)}｜DOWN {fmt_px(dn.bid)}/{fmt_px(dn.ask)}｜{price_info}"
                )
                return

        if self._placeholder_quote(up) or self._placeholder_quote(dn):
            if hedging_mode:
                await self.rest_refresh_book_once(session, str(m.up_token), reason="placeholder_hedge")
                await self.rest_refresh_book_once(session, str(m.down_token), reason="placeholder_hedge")
                up = self.orderbooks.get(m.up_token)
                dn = self.orderbooks.get(m.down_token)
                if not up or not dn:
                    return
                if self._placeholder_quote(up) or self._placeholder_quote(dn):
                    self.log_throttle(
                        key=f"placeholder:{m.slug}",
                        interval_sec=1.2,
                        msg=f"[等待] 盘口无深度(0.10/0.90占位)｜{m.slug}｜UP {fmt_px(up.bid)}/{fmt_px(up.ask)}｜DOWN {fmt_px(dn.bid)}/{fmt_px(dn.ask)}｜{price_info}"
                    )
                    return
            else:
                self.log_throttle(
                    key=f"placeholder:{m.slug}",
                    interval_sec=1.2,
                    msg=f"[等待] 盘口无深度(0.10/0.90占位)｜{m.slug}｜UP {fmt_px(up.bid)}/{fmt_px(up.ask)}｜DOWN {fmt_px(dn.bid)}/{fmt_px(dn.ask)}｜{price_info}"
                )
                return

        if (not hedging_mode) and (up_spread > SPREAD_TOL + 1e-9 or dn_spread > SPREAD_TOL + 1e-9) and (not stoploss_mode):
            await self.rest_refresh_book_once(session, str(m.up_token), reason="wide_spread_open")
            await self.rest_refresh_book_once(session, str(m.down_token), reason="wide_spread_open")
            up = self.orderbooks.get(m.up_token)
            dn = self.orderbooks.get(m.down_token)
            if not up or not dn:
                return
            up_spread = up.ask - up.bid
            dn_spread = dn.ask - dn.bid
            if (up_spread > SPREAD_TOL + 1e-9 or dn_spread > SPREAD_TOL + 1e-9):
                self.log_throttle(
                    key=f"wide:{m.slug}",
                    interval_sec=1.5,
                    msg=f"[跳过] 盘口太宽｜{m.slug}｜UP {fmt_px(up.bid)}/{fmt_px(up.ask)} spr={fmt_px(up_spread)}｜"
                        f"DOWN {fmt_px(dn.bid)}/{fmt_px(dn.ask)} spr={fmt_px(dn_spread)}｜{price_info}"
                )
                return

        target_total = 1.0 - COMPLETESET_EDGE - FEE_BUFFER

        up_tick = self.tick_cache.get(m.up_token)
        dn_tick = self.tick_cache.get(m.down_token)
        if up_tick is None:
            up_tick = await fetch_tick_size(session, m.up_token)
            self.tick_cache.set(m.up_token, up_tick)
        if dn_tick is None:
            dn_tick = await fetch_tick_size(session, m.down_token)
            self.tick_cache.set(m.down_token, dn_tick)

        up_target = clamp(min(up.bid + up_tick, up.ask - up_tick), MIN_PRICE, MAX_PRICE)
        dn_target = clamp(min(dn.bid + dn_tick, dn.ask - dn_tick), MIN_PRICE, MAX_PRICE)
        up_target = clamp(floor_to_tick(up_target, up_tick), MIN_PRICE, MAX_PRICE)
        dn_target = clamp(floor_to_tick(dn_target, dn_tick), MIN_PRICE, MAX_PRICE)

        for k, o in list(self.state.open_orders.items()):
            if o.token in (m.up_token, m.down_token) and ((o.status == "done") or (o.remaining() <= DONE_EPS_SHARES)):
                self.state.open_orders.pop(k, None)

        open_up_orders = [(k, o) for k, o in self.state.open_orders.items()
                          if (o.token == m.up_token and o.status == "open" and o.remaining() > DONE_EPS_SHARES)]
        open_dn_orders = [(k, o) for k, o in self.state.open_orders.items()
                          if (o.token == m.down_token and o.status == "open" and o.remaining() > DONE_EPS_SHARES)]
        open_up_key, open_up = (max(open_up_orders, key=lambda kv: kv[1].price) if open_up_orders else (None, None))
        open_dn_key, open_dn = (max(open_dn_orders, key=lambda kv: kv[1].price) if open_dn_orders else (None, None))

        if open_up_orders and open_dn_orders:
            self.log_throttle(
                key=f"wait_both:{m.slug}",
                interval_sec=1.0,
                msg=f"[等待] 双边都有挂单（异常）｜{m.slug}｜{self._state_line(m)}"
            )
            return

        up_cheap, up_score, up_reason = self.cheap.score(m.up_token, up.ask)
        dn_cheap, dn_score, dn_reason = self.cheap.score(m.down_token, dn.ask)

        pair_key = (str(m.up_token), str(m.down_token))

        if m.slug in self.market_done:
            self.log_throttle(
                key=f"done:{m.slug}",
                interval_sec=10.0,
                msg=f"[跳过] 已完成/已平（market_done）｜{m.slug}"
            )
            return

        first = self.first_leg.get(pair_key)

        # ✅ 末段强方向：允许从空仓直接追方向（不再被 first-leg complete-set target_total 卡死）
        if up_pos == 0 and dn_pos == 0 and gap == 0:
            if await self._try_last_stage_direction(
                session, m, p_up, trem, up, dn, up_target, dn_target, up_tick, dn_tick,
                open_up_orders, open_dn_orders, gap_filled, price_info, p_detail
            ):
                return

        # 0) 空仓：单边买（选更便宜的一边）
        if up_pos == 0 and dn_pos == 0 and gap == 0:
            if not ENABLE_ASYMMETRIC_CHEAP:
                return
            if open_up:
                await self.upsert_limit_buy(session, m.up_token, up_target, int(open_up.shares), note_cn="[维护] 空仓UP挂单跟随")
                return
            if open_dn:
                await self.upsert_limit_buy(session, m.down_token, dn_target, int(open_dn.shares), note_cn="[维护] 空仓DOWN挂单跟随")
                return
            if not (up_cheap or dn_cheap):
                self.log_throttle(
                    key=f"no_signal:{m.slug}",
                    interval_sec=1.5,
                    msg=f"[等待] 无便宜信号｜UP({up_reason})｜DOWN({dn_reason})｜{m.slug}｜{price_info}"
                )
                return
            if up_cheap and dn_cheap:
                pick_side = "UP" if up_score <= dn_score else "DOWN"
            elif up_cheap:
                pick_side = "UP"
            else:
                pick_side = "DOWN"

            use_taker_second_leg = True

            if FIRST_LEG_REQUIRE_PROFIT_EDGE:
                if pick_side == "UP":
                    sum_taker = float(up_target + dn.ask)
                    sum_maker = float(up_target + dn_target)
                    best_sum = min(sum_taker, sum_maker) if FIRST_LEG_ALLOW_MAKER_LOCK else sum_taker

                    if best_sum > float(target_total - STRICT_SUM_EPS):
                        self.log_throttle(
                            key=f"firstleg_edge_fail_up:{m.slug}",
                            interval_sec=1.2,
                            msg=f"[跳过] 第一腿UP无可锁定利润：min(sum_taker={sum_taker:.4f}, sum_maker={sum_maker:.4f}) > target_total={target_total:.4f}｜{m.slug}｜{price_info}"
                        )
                        return

                    if sum_taker <= float(target_total - STRICT_SUM_EPS):
                        use_taker_second_leg = True
                    else:
                        use_taker_second_leg = False
                        if FIRST_LEG_REQUIRE_HIT_PROB:
                            cap_other = float(dn_target)
                            p_hit = self.cheap.prob_leq(m.down_token, cap_other, min_samples=FIRST_LEG_HIT_MIN_SAMPLES)
                            if p_hit < float(FIRST_LEG_MIN_HIT_PROB):
                                self.log_throttle(
                                    key=f"firstleg_hitprob_fail_up:{m.slug}",
                                    interval_sec=1.2,
                                    msg=f"[跳过] 第一腿UP需要 maker 补齐，但命中概率不足：P(Down.ask<=cap_other={cap_other:.4f})={p_hit:.2f} < {FIRST_LEG_MIN_HIT_PROB:.2f}｜{m.slug}｜{price_info}"
                                )
                                return
                else:
                    sum_taker = float(dn_target + up.ask)
                    sum_maker = float(dn_target + up_target)
                    best_sum = min(sum_taker, sum_maker) if FIRST_LEG_ALLOW_MAKER_LOCK else sum_taker

                    if best_sum > float(target_total - STRICT_SUM_EPS):
                        self.log_throttle(
                            key=f"firstleg_edge_fail_dn:{m.slug}",
                            interval_sec=1.2,
                            msg=f"[跳过] 第一腿DOWN无可锁定利润：min(sum_taker={sum_taker:.4f}, sum_maker={sum_maker:.4f}) > target_total={target_total:.4f}｜{m.slug}｜{price_info}"
                        )
                        return

                    if sum_taker <= float(target_total - STRICT_SUM_EPS):
                        use_taker_second_leg = True
                    else:
                        use_taker_second_leg = False
                        if FIRST_LEG_REQUIRE_HIT_PROB:
                            cap_other = float(up_target)
                            p_hit = self.cheap.prob_leq(m.up_token, cap_other, min_samples=FIRST_LEG_HIT_MIN_SAMPLES)
                            if p_hit < float(FIRST_LEG_MIN_HIT_PROB):
                                self.log_throttle(
                                    key=f"firstleg_hitprob_fail_dn:{m.slug}",
                                    interval_sec=1.2,
                                    msg=f"[跳过] 第一腿DOWN需要 maker 补齐，但命中概率不足：P(Up.ask<=cap_other={cap_other:.4f})={p_hit:.2f} < {FIRST_LEG_MIN_HIT_PROB:.2f}｜{m.slug}｜{price_info}"
                                )
                                return

            first_shares = (PAIR_SHARES * NUM_LAYERS if (ENABLE_LAYERING and trem > 180) else PAIR_SHARES)
            if pick_side == "UP":
                ok = await self.upsert_limit_buy(session, m.up_token, up_target, first_shares, note_cn=f"[CHEAP触发] 先买UP（{up_reason}）")
                if ok:
                    self.cheap.mark_triggered(m.up_token)
                    self.first_leg[pair_key] = {"side": "UP", "ts": now_ts(), "shares": int(first_shares), "target_total": float(target_total), "second_leg_use_taker": bool(use_taker_second_leg)}
                    log.info(f"[CHEAP触发] {m.slug}｜先买UP {first_shares}股 @ {fmt_px(up_target)}｜原因：{up_reason}｜{price_info}｜{p_detail}")
                    log.info(self._state_line(m))
                return

            ok = await self.upsert_limit_buy(session, m.down_token, dn_target, first_shares, note_cn=f"[CHEAP触发] 先买DOWN（{dn_reason}）")
            if ok:
                self.cheap.mark_triggered(m.down_token)
                self.first_leg[pair_key] = {"side": "DOWN", "ts": now_ts(), "shares": int(first_shares), "target_total": float(target_total), "second_leg_use_taker": bool(use_taker_second_leg)}
                log.info(f"[CHEAP触发] {m.slug}｜先买DOWN {first_shares}股 @ {fmt_px(dn_target)}｜原因：{dn_reason}｜{price_info}｜{p_detail}")
                log.info(self._state_line(m))
            return

        # =========================
        # ✅ 强方向末段允许裸露：在 MAX_NAKED_GAP_SHARES 内不强制补齐（否则追方向会被自己对冲掉）
        # =========================
        skip_hedge_for_dir = False
        if gap_filled != 0 and is_last_stage:
            if (gap_filled > 0 and p_up >= STRONG_DIR_P) or (gap_filled < 0 and p_up <= (1.0 - STRONG_DIR_P)):
                if abs(int(gap_filled)) <= int(MAX_NAKED_GAP_SHARES):
                    skip_hedge_for_dir = True
                    self.log_throttle(
                        key=f"dir_naked_ok:{m.slug}",
                        interval_sec=1.0,
                        msg=f"[末段方向裸露] 允许裸露 gap={gap_filled:+d}（<= {MAX_NAKED_GAP_SHARES}）不补齐｜{m.slug}｜{price_info}",
                        level=logging.WARNING
                    )

        # 1) 裸露：补齐第二腿（仅在不允许方向裸露时执行）
        if gap_filled != 0 and (not skip_hedge_for_dir):
            if not first:
                side = "UP" if gap_filled > 0 else "DOWN"
                self.first_leg[pair_key] = {"side": side, "ts": now_ts(), "shares": int(abs(gap_filled)), "target_total": float(target_total), "second_leg_use_taker": True}
                first = self.first_leg[pair_key]

            age_sec = now_ts() - int(first.get("ts", now_ts()))
            use_taker_second = bool(first.get("second_leg_use_taker", SECOND_LEG_USE_TAKER))
            use_taker_for_hedge = (True if stoploss_mode else use_taker_second)
            if age_sec < MIN_DELAY_BEFORE_SECOND_LEG_SEC:
                self.log_throttle(
                    key=f"minwait:{m.slug}",
                    interval_sec=1.0,
                    msg=f"[等待] 第一腿后最小等待中 {age_sec}s/{MIN_DELAY_BEFORE_SECOND_LEG_SEC}s｜{m.slug}｜{self._state_line(m)}｜{price_info}",
                )
                return

            if gap_filled < 0:
                cover = int(up_open_rem)
                cover_info = f"openUP={up_open_rem}"
            else:
                cover = int(dn_open_rem)
                cover_info = f"openDOWN={dn_open_rem}"

            need_raw = max(0, int(abs(gap_filled)) - int(cover))
            need_lot = lot_optimal_hedge_shares(gap_filled=int(gap_filled), open_cover_on_hedge_side=int(cover), lot=LOT_SIZE)

            if need_raw <= 0:
                self.log_throttle(
                    key=f"hedging_covered:{m.slug}",
                    interval_sec=1.0,
                    msg=f"[补齐中] gap_filled(UP-DOWN)={gap_filled:+d} 已有挂单覆盖（{cover_info}）｜committed_gap={gap_committed:+d}｜{m.slug}｜{self._state_line(m)}｜{price_info}",
                )
                return

            if need_lot <= 0:
                self.log_throttle(
                    key=f"dust_gap:{m.slug}",
                    interval_sec=1.0,
                    msg=f"[裸露-尘埃] gap_filled={gap_filled:+d} need_raw={need_raw}(<{LOT_SIZE})，为避免翻边暂不补齐｜committed_gap={gap_committed:+d}｜{m.slug}｜{price_info}",
                    level=logging.WARNING if stoploss_mode else logging.INFO
                )
            else:
                self.log_throttle(
                    key=f"hedging:{m.slug}",
                    interval_sec=1.0,
                    msg=f"[裸露] gap_filled(UP-DOWN)={gap_filled:+d} need≈{need_lot}（raw={need_raw} {cover_info}）｜committed_gap={gap_committed:+d}｜{m.slug}｜UP均价={fmt_px(self.state.avg_cost(m.up_token))}｜DOWN均价={fmt_px(self.state.avg_cost(m.down_token))}｜{price_info}",
                )

                def _cap_stoploss_shares(px_allow: float, want: int) -> int:
                    max_by_usd = int(math.floor(STOPLOSS_MAX_USD / max(px_allow, MIN_PRICE)))
                    capn = min(int(want), int(STOPLOSS_MAX_EXTRA_SHARES), int(max_by_usd))
                    capn = (capn // MIN_ORDER_SHARES) * MIN_ORDER_SHARES
                    return int(capn)

                if gap > 0:
                    exposed_avg = self.state.avg_cost(m.up_token)
                    target_total_local = float(first.get("target_total", target_total))
                    cap = clamp(target_total_local - exposed_avg, MIN_PRICE, MAX_PRICE)
                    cap = floor_to_tick(cap, dn_tick)

                    allowed_normal = floor_to_tick(cap, dn_tick)
                    sum_cap = clamp(1.0 - STRICT_SUM_EPS - exposed_avg, MIN_PRICE, MAX_PRICE)
                    sum_cap = floor_to_tick(sum_cap, dn_tick)

                    allowed_stop = min(sum_cap, cap + CHASE_MAX_DELTA, STOPLOSS_MAX_PRICE)
                    if STRICT_COMPLETESET_SUM:
                        allowed_stop = min(allowed_stop, cap)
                    allowed_stop = floor_to_tick(clamp(allowed_stop, MIN_PRICE, MAX_PRICE), dn_tick)

                    if open_dn:
                        target_allow = allowed_stop if stoploss_mode else allowed_normal
                        px = min(dn.ask, target_allow) if use_taker_for_hedge else min(dn_target, target_allow)
                        px = min(px, cap) if STRICT_COMPLETESET_SUM else px
                        px = clamp(floor_to_tick(px, dn_tick), MIN_PRICE, MAX_PRICE)
                        await self.upsert_limit_buy(session, m.down_token, px, need_lot, note_cn=f"[维护补齐] {'止损/最后阶段' if stoploss_mode else '普通'} allowed={fmt_px(target_allow)}")
                        return

                    if open_up_orders:
                        self.log_throttle(
                            key=f"cancel_open_up_for_hedge:{m.slug}",
                            interval_sec=1.0,
                            msg=f"[撤单] UP 裸露且有UP挂单在外，先撤UP再补DOWN｜{m.slug}｜{self._state_line(m)}"
                        )
                        for ok, oo in list(open_up_orders):
                            await self.cancel_order_safely(ok, oo, reason="hedge-cancel-up")
                        return

                    if stoploss_mode:
                        if dn.ask <= allowed_stop + 1e-12:
                            px = dn.ask if use_taker_for_hedge else dn_target
                            px = min(px, allowed_stop, cap)
                            px = clamp(floor_to_tick(px, dn_tick), MIN_PRICE, MAX_PRICE)
                            need_sl = _cap_stoploss_shares(px, need_lot)
                            if need_sl < MIN_SHARES_PER_ORDER:
                                self.log_throttle(
                                    key=f"stop_budget_dn:{m.slug}",
                                    interval_sec=1.0,
                                    msg=f"[止损待机] 预算不足：STOPLOSS_MAX_USD={fmt_money(STOPLOSS_MAX_USD)} px≈{fmt_px(px)} -> need_sl={need_sl}（<MIN）｜{m.slug}"
                                )
                                return
                            ok = await self.upsert_limit_buy(session, m.down_token, px, need_sl,
                                                             note_cn=f"[止损补齐] allowed={fmt_px(allowed_stop)} P_dn={p_dn:.3f}")
                            if ok:
                                log.info(f"[止损补齐] {m.slug}｜买DOWN {need_sl}股 @ {fmt_px(px)}｜cap={fmt_px(cap)}｜{price_info}｜{p_detail}")
                                log.info(self._state_line(m))
                            return
                        return

                    force_hedge = hedging_mode and (age_sec >= FORCE_HEDGE_AFTER_SEC)
                    if force_hedge:
                        px = dn.ask if (FORCE_HEDGE_USE_TAKER and dn.ask > 0) else dn_target
                        px = min(px, FORCE_HEDGE_MAX_PRICE, MAX_PRICE, cap)
                        px = clamp(floor_to_tick(px, dn_tick), MIN_PRICE, MAX_PRICE)

                        budget = min(FORCE_HEDGE_MAX_USD, max(0.0, MAX_TOTAL_USD - self.state.total_deployed()))
                        max_shares = int(math.floor(budget / max(px, MIN_PRICE))) if budget > 0 else 0
                        max_shares = (max_shares // MIN_ORDER_SHARES) * MIN_ORDER_SHARES
                        do_shares = min(need_lot, max_shares)
                        do_shares = (int(do_shares) // MIN_ORDER_SHARES) * MIN_ORDER_SHARES

                        if do_shares >= MIN_SHARES_PER_ORDER:
                            ok = await self.upsert_limit_buy(
                                session,
                                token=m.down_token,
                                price=px,
                                desired_shares=do_shares,
                                note_cn=f"[强制对冲] 裸露{int(age_sec)}s gap={int(gap)} cap={fmt_px(cap)}",
                            )
                            if ok:
                                self.log.info(f"[强制对冲] {market_key} 买DOWN {do_shares}股 @ {fmt_px(px)} (budget≈{budget:.2f})")
                        return

                    if allowed_normal >= MIN_PRICE + 1e-12:
                        px_base = dn.ask if use_taker_second else dn_target
                        px = min(px_base, allowed_normal, cap)
                        px = clamp(floor_to_tick(px, dn_tick), MIN_PRICE, MAX_PRICE)
                        ok = await self.upsert_limit_buy(
                            session,
                            token=m.down_token,
                            price=px,
                            desired_shares=need_lot,
                            note_cn=f"[补齐] {dn_reason} cap={fmt_px(cap)}",
                        )
                        if ok:
                            self.log.info(f"[补齐] {market_key} 买DOWN {need_lot}股 @ {fmt_px(px)} | cap={fmt_px(cap)}")
                        return
                    return

                if gap < 0:
                    exposed_avg = self.state.avg_cost(m.down_token)
                    target_total_local = float(first.get("target_total", target_total))
                    cap = clamp(target_total_local - exposed_avg, MIN_PRICE, MAX_PRICE)
                    cap = floor_to_tick(cap, up_tick)

                    allowed_normal = floor_to_tick(cap, up_tick)
                    sum_cap = clamp(1.0 - STRICT_SUM_EPS - exposed_avg, MIN_PRICE, MAX_PRICE)
                    sum_cap = floor_to_tick(sum_cap, up_tick)

                    allowed_stop = min(sum_cap, cap + CHASE_MAX_DELTA, STOPLOSS_MAX_PRICE)
                    if STRICT_COMPLETESET_SUM:
                        allowed_stop = min(allowed_stop, cap)
                    allowed_stop = floor_to_tick(clamp(allowed_stop, MIN_PRICE, MAX_PRICE), up_tick)

                    if open_up:
                        target_allow = allowed_stop if stoploss_mode else allowed_normal
                        px = min(up.ask, target_allow) if use_taker_for_hedge else min(up_target, target_allow)
                        px = min(px, cap) if STRICT_COMPLETESET_SUM else px
                        px = clamp(floor_to_tick(px, up_tick), MIN_PRICE, MAX_PRICE)
                        await self.upsert_limit_buy(session, m.up_token, px, need_lot, note_cn=f"[维护补齐] {'止损/最后阶段' if stoploss_mode else '普通'} allowed={fmt_px(target_allow)}")
                        return

                    if open_dn_orders:
                        self.log_throttle(
                            key=f"cancel_overweight_dn:{m.slug}",
                            interval_sec=1.0,
                            msg=f"[撤单] DOWN 裸露中发现 DOWN 挂单在外，先撤单再补UP｜{m.slug}｜{self._state_line(m)}"
                        )
                        for ok, oo in list(open_dn_orders):
                            await self.cancel_order_safely(ok, oo, reason="hedge-cancel-dn")
                        return

                    if stoploss_mode:
                        if up.ask <= allowed_stop + 1e-12:
                            px = up.ask if use_taker_for_hedge else up_target
                            px = min(px, allowed_stop, cap)
                            px = clamp(floor_to_tick(px, up_tick), MIN_PRICE, MAX_PRICE)
                            need_sl = _cap_stoploss_shares(px, need_lot)
                            if need_sl < MIN_SHARES_PER_ORDER:
                                self.log_throttle(
                                    key=f"stop_budget_up:{m.slug}",
                                    interval_sec=1.0,
                                    msg=f"[止损待机] 预算不足：STOPLOSS_MAX_USD={fmt_money(STOPLOSS_MAX_USD)} px≈{fmt_px(px)} -> need_sl={need_sl}（<MIN）｜{m.slug}"
                                )
                                return
                            ok = await self.upsert_limit_buy(session, m.up_token, px, need_sl,
                                                             note_cn=f"[止损补齐] allowed={fmt_px(allowed_stop)} P_up={p_up:.3f}")
                            if ok:
                                log.info(f"[止损补齐] {m.slug}｜买UP {need_sl}股 @ {fmt_px(px)}｜cap={fmt_px(cap)}｜{price_info}｜{p_detail}")
                                log.info(self._state_line(m))
                            return
                        return

                    force_hedge = hedging_mode and (age_sec >= FORCE_HEDGE_AFTER_SEC)
                    if force_hedge:
                        px = up.ask if (FORCE_HEDGE_USE_TAKER and up.ask > 0) else up_target
                        px = min(px, FORCE_HEDGE_MAX_PRICE, MAX_PRICE, cap)
                        px = clamp(floor_to_tick(px, up_tick), MIN_PRICE, MAX_PRICE)

                        budget = min(FORCE_HEDGE_MAX_USD, max(0.0, MAX_TOTAL_USD - self.state.total_deployed()))
                        max_shares = int(math.floor(budget / max(px, MIN_PRICE))) if budget > 0 else 0
                        max_shares = (max_shares // MIN_ORDER_SHARES) * MIN_ORDER_SHARES
                        do_shares = min(need_lot, max_shares)
                        do_shares = (int(do_shares) // MIN_ORDER_SHARES) * MIN_ORDER_SHARES

                        if do_shares >= MIN_SHARES_PER_ORDER:
                            ok = await self.upsert_limit_buy(
                                session,
                                token=m.up_token,
                                price=px,
                                desired_shares=do_shares,
                                note_cn=f"[强制对冲] 裸露{int(age_sec)}s gap={int(gap)} cap={fmt_px(cap)}",
                            )
                            if ok:
                                self.log.info(f"[强制对冲] {market_key} 买UP {do_shares}股 @ {fmt_px(px)} (budget≈{budget:.2f})")
                        return

                    if allowed_normal >= MIN_PRICE + 1e-12:
                        px_base = up.ask if use_taker_second else up_target
                        px = min(px_base, allowed_normal, cap)
                        px = clamp(floor_to_tick(px, up_tick), MIN_PRICE, MAX_PRICE)
                        ok = await self.upsert_limit_buy(
                            session,
                            token=m.up_token,
                            price=px,
                            desired_shares=need_lot,
                            note_cn=f"[补齐] {up_reason} cap={fmt_px(cap)}",
                        )
                        if ok:
                            self.log.info(f"[补齐] {market_key} 买UP {need_lot}股 @ {fmt_px(px)} | cap={fmt_px(cap)}")
                        return
                    return

        # ✅ 无论是否 paired，只要末段强方向，就尝试追方向（现在不会再被 0.97 卡死）
        if await self._try_last_stage_direction(
            session, m, p_up, trem, up, dn, up_target, dn_target, up_tick, dn_tick,
            open_up_orders, open_dn_orders, gap_filled, price_info, p_detail
        ):
            return

        # =========================
        # paired / scale-in / WS 对账
        # =========================
        paired = int(min(self.state.filled_int(m.up_token), self.state.filled_int(m.down_token)))
        if paired <= 0:
            return
        if paired >= int(SCALE_IN_MAX_PAIRED_SHARES_PER_MARKET):
            self.log_throttle(
                key=f"scalein_max:{m.slug}",
                interval_sec=2.0,
                msg=f"[跳过] Scale-in 达到上限 paired={paired}/{SCALE_IN_MAX_PAIRED_SHARES_PER_MARKET}｜{m.slug}"
            )
            return

        # ✅ WS 对账：只有 user WS 在线时才做
        if (not DRY_RUN) and self.clob and self.user_ws_online and (time.time() - float(self._last_ws_compare_ts) >= 8.0):
            self._last_ws_compare_ts = time.time()
            for tok in (m.up_token, m.down_token):
                ws_sh = float(self.state.ws_filled_total.get(str(tok), 0.0))
                loc_sh = float(self.state.filled_total.get(str(tok), 0.0))
                diff = ws_sh - loc_sh
                if abs(diff) >= 0.51:
                    log.warning(f"[WS对账] {m.slug} token={tok} local={loc_sh:.3f} ws={ws_sh:.3f} diff={diff:.3f} -> 强制回灌REST trades")
                    await self.bootstrap_from_trades([m], force=True)
                    break

        # ✅ scale-in：仍严格要求 gap==0（避免越做越歪）
        if gap_filled != 0:
            return

        now_wall = time.time()
        last_si = float(self._last_scalein_ts_by_slug.get(m.slug, 0.0))
        if now_wall - last_si < float(SCALE_IN_COOLDOWN_SEC):
            return

        cur_avg_total = (self.state.filled_cost_total.get(m.up_token, 0.0) + self.state.filled_cost_total.get(m.down_token, 0.0)) / max(1, paired)
        maker_total = float(up_target + dn_target)
        taker_total = float(up.ask + dn.ask)
        best_total = min(maker_total, taker_total)

        desired_total = min(1.0 - COMPLETESET_EDGE - FEE_BUFFER, cur_avg_total - SCALE_IN_IMPROVE_EPS)
        desired_total = clamp(desired_total, 2 * MIN_PRICE, 1.0 - 1e-9)

        if best_total >= desired_total - 1e-12:
            return

        add_shares = int(SCALE_IN_STEP_SHARES)
        if add_shares < MIN_SHARES_PER_ORDER:
            return

        est_need = add_shares * min(up_target, dn_target)
        if (self.state.total_deployed() + est_need) > (MAX_TOTAL_USD - 1e-9):
            self.log_throttle(
                key=f"scalein_budget:{m.slug}",
                interval_sec=2.0,
                msg=f"[跳过] Scale-in 预算不足｜{m.slug}｜need≈{fmt_money(est_need)} total={fmt_money(self.state.total_deployed())}/{fmt_money(MAX_TOTAL_USD)}"
            )
            return

        if open_up_orders or open_dn_orders:
            return

        side_first = "UP" if up_target <= dn_target else "DOWN"
        tok_first = m.up_token if side_first == "UP" else m.down_token
        px_first = up_target if side_first == "UP" else dn_target

        ok = await self.upsert_limit_buy(session, tok_first, px_first, add_shares,
                                         note_cn=f"[Scale-in] desire_total={fmt_px(desired_total)} best={fmt_px(best_total)} cur_avg={fmt_px(cur_avg_total)}")
        if ok:
            self.first_leg[pair_key] = {
                "side": side_first,
                "ts": now_ts(),
                "shares": add_shares,
                "target_total": float(desired_total),
            }
            self._last_scalein_ts_by_slug[m.slug] = now_wall
            log.info(
                f"[Scale-in] {m.slug}｜paired={paired} cur_avg={fmt_px(cur_avg_total)}｜"
                f"best_total={fmt_px(best_total)} desire_total={fmt_px(desired_total)}｜"
                f"先买{side_first} {add_shares}股 @ {fmt_px(px_first)}"
            )

    async def purge_stale_orders(self):
        now = now_ts()
        to_del: List[Tuple[str, LiveOrder, str]] = []
        for key, o in self.state.open_orders.items():
            if (o.status == "done") or (o.remaining() <= DONE_EPS_SHARES):
                to_del.append((key, o, "done"))
                continue
            if now - o.created_ts > ORDER_TTL_SEC:
                to_del.append((key, o, "ttl"))

        for key, o, why in to_del:
            await self.cancel_order_safely(key, o, reason=f"purge-{why}")

        if len(self.state.open_orders) > MAX_OPEN_ORDERS:
            items = sorted(self.state.open_orders.items(), key=lambda kv: kv[1].created_ts)
            for key, o in items[: len(items) - MAX_OPEN_ORDERS]:
                await self.cancel_order_safely(key, o, reason="purge-maxopen")

# =========================
# WS Clients
# =========================
async def ws_clob_user(bot: "CompleteSetMakerBotWS", token_ids: List[str], stop_evt: asyncio.Event):
    if not token_ids:
        return
    if DRY_RUN or (not bot.clob):
        log.info("[WS-USER] DRY_RUN 或未初始化 LIVE client，跳过 user WS")
        return

    creds = bot.api_creds or {}
    auth = {
        "apiKey": creds.get("apiKey"),
        "secret": creds.get("secret"),
        "passphrase": creds.get("passphrase"),
    }
    if not (auth.get("apiKey") and auth.get("secret") and auth.get("passphrase")):
        log.info("[WS-USER] api creds 字段不完整（apiKey/secret/passphrase），跳过 user WS")
        bot.user_ws_online = False
        return

    sub = {"assets_ids": token_ids, "type": "user", "auth": auth}

    def _handle_trade(obj: Dict[str, Any]):
        side_raw = (obj.get("side") or obj.get("order_side") or obj.get("taker_side") or obj.get("maker_side") or "").lower()
        is_buy = side_raw in ("buy", "bid", "b")
        if not is_buy:
            side2 = (obj.get("direction") or obj.get("action") or "").lower()
            is_buy = side2 in ("buy", "bid")
        if not is_buy:
            return

        aid = obj.get("asset_id") or obj.get("assetId") or obj.get("token_id") or obj.get("tokenId") or obj.get("asset")
        if not aid:
            return
        token = str(aid)

        qty = safe_float(obj.get("size") or obj.get("quantity") or obj.get("amount") or obj.get("filled_size") or obj.get("filledSize") or obj.get("qty"))
        px = safe_float(obj.get("price") or obj.get("fill_price") or obj.get("fillPrice") or obj.get("avg_price") or obj.get("avgPrice"))
        if qty is None or qty <= 0:
            return
        if px is None:
            px = 0.0

        bot.state.ws_add_buy_filled(token, float(qty), float(qty) * float(px))

    while not stop_evt.is_set():
        try:
            async with websockets.connect(CLOB_WSS_USER, ping_interval=15, ping_timeout=10) as ws:
                await ws.send(json.dumps(sub))
                bot.user_ws_online = True
                log.info(f"[WS-USER] 已订阅 User Channel tokens={len(token_ids)}")

                async for msg in ws:
                    if stop_evt.is_set():
                        break
                    try:
                        j = json.loads(msg)
                    except Exception:
                        continue

                    def handle_one(obj: Dict[str, Any]):
                        et = (obj.get("event_type") or obj.get("type") or "").lower()
                        if et in ("trade", "fill", "match", "user_trade", "usertrade"):
                            _handle_trade(obj)
                            return
                        data = obj.get("data") or obj.get("payload")
                        if isinstance(data, dict):
                            et2 = (data.get("event_type") or data.get("type") or et).lower()
                            if et2 in ("trade", "fill", "match", "user_trade", "usertrade"):
                                _handle_trade(data)

                    if isinstance(j, list):
                        for one in j:
                            if isinstance(one, dict):
                                handle_one(one)
                    elif isinstance(j, dict):
                        handle_one(j)

        except Exception as e:
            bot.user_ws_online = False
            log.info(f"[WS-USER] 断线重连：{e}")
            await asyncio.sleep(1.0)

async def ws_clob_market(orderbooks: OrderbookStore, token_ids: List[str], stop_evt: asyncio.Event):
    if not token_ids:
        return
    sub = {"assets_ids": token_ids, "type": "market"}

    while not stop_evt.is_set():
        try:
            async with websockets.connect(CLOB_WSS_MARKET, ping_interval=15, ping_timeout=10) as ws:
                await ws.send(json.dumps(sub))
                log.info(f"[WS-CLOB] 已订阅 Market Channel tokens={len(token_ids)}")

                async for msg in ws:
                    if stop_evt.is_set():
                        break
                    try:
                        j = json.loads(msg)
                    except Exception:
                        continue

                    def handle_one(obj: Dict[str, Any]):
                        et = (obj.get("event_type") or obj.get("type") or "").lower()
                        ts_ms = safe_float(obj.get("timestamp"))
                        if ts_ms is None:
                            ts_ms = int(time.time() * 1000)
                        else:
                            ts_ms = int(ts_ms)

                        if et == "book":
                            asset_id = obj.get("asset_id") or obj.get("assetId") or obj.get("token_id") or obj.get("tokenId")
                            bids = obj.get("bids") or obj.get("buys") or []
                            asks = obj.get("asks") or obj.get("sells") or []
                            if asset_id:
                                orderbooks.update_from_ws(str(asset_id), bids, asks, ts_ms, src="book")
                        elif et == "price_change":
                            pcs = obj.get("price_changes") or obj.get("priceChanges") or []
                            if isinstance(pcs, list):
                                for pc in pcs:
                                    if not isinstance(pc, dict):
                                        continue
                                    aid = pc.get("asset_id") or pc.get("assetId") or pc.get("token_id") or pc.get("tokenId")
                                    bb = safe_float(pc.get("best_bid") or pc.get("bestBid"))
                                    ba = safe_float(pc.get("best_ask") or pc.get("bestAsk"))
                                    if aid and (ba is not None) and (ba > 0):
                                        orderbooks.update_best(str(aid), float(bb or 0.0), float(ba), ts_ms, src="price_change")

                    if isinstance(j, list):
                        for one in j:
                            if isinstance(one, dict):
                                handle_one(one)
                    elif isinstance(j, dict):
                        handle_one(j)

        except Exception as e:
            log.info(f"[WS-CLOB] 连接/订阅异常，2秒后重连：{e}")
            await asyncio.sleep(2.0)

async def ws_binance_bookticker(prices: PriceFeed, symbol: str, stop_evt: asyncio.Event):
    sym_l = symbol.lower()
    url = f"wss://stream.binance.com:9443/ws/{sym_l}@bookTicker"
    while not stop_evt.is_set():
        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=10) as ws:
                log.info(f"[WS-BINANCE] 已连接 {symbol} bookTicker")
                async for msg in ws:
                    if stop_evt.is_set():
                        break
                    try:
                        j = json.loads(msg)
                        bid = safe_float(j.get("b"))
                        ask = safe_float(j.get("a"))
                        if bid is None or ask is None:
                            continue
                        mid = (bid + ask) / 2.0
                        ts_ms = int(time.time() * 1000)
                        prices.update(symbol, mid, ts_ms, "binance_ws")
                    except Exception:
                        continue
        except Exception as e:
            log.info(f"[WS-BINANCE] 异常，2秒后重连：{e}")
            await asyncio.sleep(2.0)

async def ws_rtds_crypto_prices(prices: PriceFeed, symbols: List[str], stop_evt: asyncio.Event):
    sym_set = set(symbols)

    def build_sub(filters: Optional[str]):
        sub = {"action": "subscribe", "subscriptions": [{"topic": "crypto_prices", "type": "update"}]}
        if filters:
            sub["subscriptions"][0]["filters"] = filters
        return sub

    filters = "symbols=" + ",".join([s.replace("USDT", "") for s in symbols])
    tried_no_filter = False

    while not stop_evt.is_set():
        try:
            async with websockets.connect(RTDS_WSS, ping_interval=15, ping_timeout=10) as ws:
                await ws.send(json.dumps(build_sub(filters if not tried_no_filter else None)))
                log.info(f"[WS-RTDS] 已订阅 crypto_prices（filters={'有' if not tried_no_filter else '无'}）")

                async for msg in ws:
                    if stop_evt.is_set():
                        break
                    try:
                        j = json.loads(msg)
                    except Exception:
                        continue

                    if j.get("topic") != "crypto_prices":
                        continue
                    payload = j.get("payload") or {}
                    sym = payload.get("symbol") or payload.get("ticker") or payload.get("asset")
                    px = safe_float(payload.get("price") or payload.get("mid") or payload.get("value"))

                    ts_ms = safe_float(j.get("timestamp"))
                    if ts_ms is None:
                        ts_ms = int(time.time() * 1000)
                    else:
                        ts_ms = int(ts_ms)

                    if sym and px:
                        sym = str(sym).upper()
                        mapped = sym + "USDT" if sym in {"ETH", "BTC", "SOL", "XRP"} else sym
                        if mapped in sym_set:
                            prices.update(mapped, float(px), ts_ms, "polymarket_rtds")

        except Exception as e:
            log.info(f"[WS-RTDS] 异常，2秒后重连：{e}")
            if not tried_no_filter:
                tried_no_filter = True
                log.info("[WS-RTDS] filters 可能不兼容，下一次将使用无 filters 订阅（兜底）")
            await asyncio.sleep(2.0)

# =========================
# 主循环
# =========================
async def main():
    bot = CompleteSetMakerBotWS()

    log.info(f"15m bot 启动：模式={'模拟' if DRY_RUN else 'LIVE'}")
    if (not DRY_RUN) and (not LIVE_CONFIRM):
        log.info("[提示] LIVE 模式但 LIVE_CONFIRM=False：不会真实下单（安全挡板）")

    stop_evt = asyncio.Event()
    tasks: List[asyncio.Task] = []

    async with aiohttp.ClientSession() as session:
        markets = await discover_current_round(session)
        if SINGLE_MARKET_ONLY:
            markets = markets[:1]
        if not markets:
            log.info("[启动失败] 没发现当前15分钟市场（Gamma slug 不存在或网络问题）")
            return

        bot.on_new_markets(markets)
        await bot.bootstrap_from_trades(markets)

        # 后台：自动 redeem（监听已结束盘的 slug，redeemable=true 时上链 redeemPositions）
        pending_redeem_q: asyncio.Queue[List[str]] = asyncio.Queue()
        stop_all = asyncio.Event()
        redeem_task = asyncio.create_task(auto_redeem_worker(session, pending_redeem_q, stop_all))

        async def start_ws_for_markets(markets_: List[MarketInfo]) -> Tuple[asyncio.Event, List[asyncio.Task]]:
            _stop = asyncio.Event()
            token_ids = []
            for mm in markets_:
                token_ids.extend([mm.up_token, mm.down_token])

            _tasks: List[asyncio.Task] = []
            _tasks.append(asyncio.create_task(ws_clob_market(bot.orderbooks, token_ids, _stop)))
            if (not DRY_RUN) and bot.clob:
                _tasks.append(asyncio.create_task(ws_clob_user(bot, token_ids, _stop)))
            underlyings = [mm.underlying for mm in markets_]
            _tasks.append(asyncio.create_task(ws_rtds_crypto_prices(bot.prices, underlyings, _stop)))
            for sym in underlyings:
                _tasks.append(asyncio.create_task(ws_binance_bookticker(bot.prices, sym, _stop)))
            # Data-API positions monitor (reconcile local vs on-chain holdings)
            if POSITION_MONITOR_ENABLE:
                _tasks.append(asyncio.create_task(positions_monitor_loop(bot, session, _stop)))
            return _stop, _tasks

        stop_evt, tasks = await start_ws_for_markets(bot.markets)
        last_discover = 0.0

        try:
            while True:
                if time.time() - last_discover >= DISCOVER_EVERY_SEC:
                    last_discover = time.time()
                    new_markets = await discover_current_round(session)
                    if new_markets and (new_markets[0].start_ts != bot.markets[0].start_ts):
                        log.info(f"[换盘] 发现新15分钟盘：{new_markets[0].slug}（切换WS订阅）")
                        # old 15m盘结束：加入自动redeem等待队列
                        try:
                            if AUTO_REDEEM_ENABLE and bot.markets:
                                await pending_redeem_q.put([m.slug for m in bot.markets])
                        except Exception:
                            pass
                        stop_evt.set()
                        await cancel_and_gather(tasks, tag="WS(old)", timeout=3.0)
                        if SINGLE_MARKET_ONLY:
                            new_markets = new_markets[:1]
                        bot.on_new_markets(new_markets)
                        await bot.bootstrap_from_trades(new_markets)
                        stop_evt, tasks = await start_ws_for_markets(bot.markets)

                await bot.reconcile_live_orders()
                await bot.purge_stale_orders()

                for m in bot.markets:
                    await bot.try_place_complete_set(session, m)

                await asyncio.sleep(0.05)

        except (KeyboardInterrupt, asyncio.CancelledError):
            bot.request_stop("KeyboardInterrupt/Cancelled")
        finally:
            await bot.cancel_all_live_orders("shutdown")
            stop_evt.set()
            await cancel_and_gather(tasks, tag="WS(final)", timeout=3.0)
            stop_all.set()
            await cancel_and_gather([redeem_task], tag="redeem", timeout=3.0)
            log.info("[退出] 已停止。")

if __name__ == "__main__":
    asyncio.run(main())
