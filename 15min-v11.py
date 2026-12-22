#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import time
import json
import math
import logging
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

import requests

# =========================
# LIVE trading (py-clob-client)
# =========================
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
# CONFIG (all in code)
# =========================
DRY_RUN: bool = False

# --- LIVE toggles (must set DRY_RUN=False AND LIVE_CONFIRM=True to actually trade) ---
LIVE_CONFIRM: bool = True  # !!! 防误触：默认 False，不会真实下单
POLY_HOST = "https://clob.polymarket.com"
POLY_CHAIN_ID = 137  # Polygon mainnet
POLY_PRIVATE_KEY = ""  # TODO
POLY_FUNDER = ""       # TODO (Email/Magic/proxy钱包常用)
POLY_SIGNATURE_TYPE = 1     # 0=EOA/Metamask, 1=Email/Magic, 2=Browser proxy
POLY_NEGRISK: bool = False  # 遇到相关报错再改

GAMMA_API = "https://gamma-api.polymarket.com"
CLOB_API = "https://clob.polymarket.com"
BINANCE_API = "https://api.binance.com"

# 建议你 live test 先只跑 btc，其他注释掉
ASSETS = [
    ("btc", "BTCUSDT"),
    # ("eth", "ETHUSDT"),
    # ("sol", "SOLUSDT"),
    # ("xrp", "XRPUSDT"),
]

START_CASH = 20.0

LOOP_SECONDS = 2.0
DISCOVER_EVERY_LOOPS = 8

SPREAD_TOL = 0.03
TICK = 0.01
MIN_PRICE = 0.06
MAX_PRICE = 0.94

# complete-set maker logic
COMPLETESET_EDGE = 0.005
FEE_BUFFER = 0.000
PROBE_USD = 5.0

MAX_USD_PER_MARKET = 20.0
MAX_TOTAL_USD = 20.0

# order management
ORDER_TTL_SEC = 10
MAX_OPEN_ORDERS = 2

# DRY-RUN maker fill simulation
DRYRUN_MAKER_FILL_RATE = 0.18
DRYRUN_MAKER_MIN_FILL_SHARES = 1.0

# --- sizing + safety + stop ---
INTEGER_SHARES: bool = True
MIN_SHARES_PER_ORDER: int = 5
STOP_AFTER_N_ORDERS: int = 5   # 成功 post 的 NEW/REPLACE 累计到 5 就停；0=不限制

# --- anti-spam replace (avoid high-frequency cancel/post) ---
MIN_REQUOTE_SEC: float = 8.0
MIN_REPRICE_DELTA: float = 2 * TICK

# --- DEBUG / visibility ---
DEBUG_BOOK_EVERY_LOOPS = 5
NOBOOK_LOG_COOLDOWN_SEC = 20

# --- optional: allow taker even if spread wide (default off) ---
ALLOW_WIDE_SPREAD_TAKER = False

# =========================
# Logging
# =========================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
log = logging.getLogger("pm-15m-bot")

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

def http_get(url: str, params: Optional[Dict[str, Any]] = None, timeout: float = 10.0) -> Any:
    r = requests.get(url, params=params, timeout=timeout)
    r.raise_for_status()
    return r.json()

# =========================
# Market resolution
# =========================
@dataclass
class MarketInfo:
    slug: str
    up_token: str
    down_token: str
    underlying: str
    start_ts: int

def get_gamma_market_by_slug(slug: str) -> Optional[Dict[str, Any]]:
    url = f"{GAMMA_API}/markets/slug/{slug}"
    try:
        return http_get(url, timeout=10.0)
    except Exception as e:
        log.warning(f"[GAMMA] slug fetch failed: {slug} | {e}")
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

def discover_current_round() -> List[MarketInfo]:
    start = floor_to_15m(now_ts())
    infos: List[MarketInfo] = []
    for prefix, symbol in ASSETS:
        slug = f"{prefix}-updown-15m-{start}"
        m = get_gamma_market_by_slug(slug)
        if not m:
            continue
        pair = resolve_up_down_tokens(m)
        if not pair:
            log.warning(f"Could not resolve Up/Down tokens for {slug} (outcomes type={type(m.get('outcomes')).__name__}).")
            continue
        up_token, down_token = pair
        infos.append(MarketInfo(slug=slug, up_token=up_token, down_token=down_token, underlying=symbol, start_ts=start))
    return infos

# =========================
# Orderbook parsing
# =========================
def get_book(token_id: str) -> Optional[Dict[str, Any]]:
    try:
        return http_get(f"{CLOB_API}/book", params={"token_id": token_id}, timeout=10.0)
    except Exception as e:
        log.warning(f"[BOOK] token_id={token_id} fetch failed: {e}")
        return None

def parse_level(level: Any) -> Optional[Tuple[float, float]]:
    if isinstance(level, dict):
        p = safe_float(level.get("price"))
        s = safe_float(level.get("size"))
        if p is None or s is None:
            return None
        return p, s
    if isinstance(level, (list, tuple)) and len(level) >= 2:
        p = safe_float(level[0])
        s = safe_float(level[1])
        if p is None or s is None:
            return None
        return p, s
    return None

def best_bid_ask(book: Dict[str, Any]) -> Optional[Tuple[float, float, float, float]]:
    bids = book.get("bids") or []
    asks = book.get("asks") or []
    best_bid = None
    best_bid_sz = 0.0
    for lv in bids:
        ps = parse_level(lv)
        if not ps:
            continue
        p, s = ps
        if best_bid is None or p > best_bid:
            best_bid = p
            best_bid_sz = s

    best_ask = None
    best_ask_sz = 0.0
    for lv in asks:
        ps = parse_level(lv)
        if not ps:
            continue
        p, s = ps
        if best_ask is None or p < best_ask:
            best_ask = p
            best_ask_sz = s

    if best_bid is None or best_ask is None:
        return None
    return float(best_bid), float(best_bid_sz), float(best_ask), float(best_ask_sz)

# =========================
# Binance mid
# =========================
def binance_mid(symbol: str) -> Optional[float]:
    try:
        j = http_get(f"{BINANCE_API}/api/v3/ticker/bookTicker", params={"symbol": symbol}, timeout=10.0)
        bid = safe_float(j.get("bidPrice"))
        ask = safe_float(j.get("askPrice"))
        if bid is None or ask is None:
            return None
        return (bid + ask) / 2.0
    except Exception:
        return None

# =========================
# Virtual state & orders
# =========================
@dataclass
class LimitOrder:
    token: str
    price: float
    shares: float
    created_ts: int
    filled: float = 0.0
    last_update_ts: int = 0
    order_id: Optional[str] = None  # LIVE order id/hash if available

@dataclass
class VirtualState:
    cash: float = START_CASH
    spent: float = 0.0
    pos: Dict[str, float] = field(default_factory=dict)
    open_orders: Dict[str, LimitOrder] = field(default_factory=dict)

    def position(self, token: str) -> float:
        return float(self.pos.get(token, 0.0))

    def add_pos(self, token: str, shares: float):
        self.pos[token] = self.position(token) + shares

    def cost(self, usd: float):
        self.cash -= usd
        self.spent += usd

    def can_spend(self, usd: float) -> bool:
        return (self.cash - usd) >= -1e-9

    def reserved_open(self) -> float:
        total = 0.0
        for o in self.open_orders.values():
            rem = max(0.0, o.shares - o.filled)
            total += rem * o.price
        return total

    def can_reserve(self, usd: float) -> bool:
        return (self.cash - self.reserved_open() - usd) >= -1e-9

# =========================
# Bot
# =========================
class CompleteSetMakerBot:
    def __init__(self):
        self.state = VirtualState(cash=START_CASH, spent=0.0)
        self.markets: List[MarketInfo] = []
        self.loop_i = 0

        self.order_actions = 0  # successful posts only
        self.epoch_keys: set = set()

        self.clob = None
        self._last_nobook_log: Dict[str, int] = {}

        if not DRY_RUN:
            self.init_live_client()

    # ---------- LIVE ----------
    def init_live_client(self):
        if ClobClient is None:
            raise RuntimeError("py-clob-client 未安装：pip install py-clob-client")

        if not POLY_PRIVATE_KEY or POLY_PRIVATE_KEY.strip() == "0x...":
            raise RuntimeError("请在 CONFIG 里填写 POLY_PRIVATE_KEY")
        if not POLY_FUNDER or POLY_FUNDER.strip() == "0x...":
            raise RuntimeError("请在 CONFIG 里填写 POLY_FUNDER")

        self.clob = ClobClient(
            POLY_HOST,
            key=POLY_PRIVATE_KEY,
            chain_id=POLY_CHAIN_ID,
            signature_type=POLY_SIGNATURE_TYPE,
            funder=POLY_FUNDER,
        )
        self.clob.set_api_creds(self.clob.create_or_derive_api_creds())
        log.info("[LIVE] ClobClient initialized. signature_type=%s funder=%s", POLY_SIGNATURE_TYPE, POLY_FUNDER)

    def live_cancel(self, order_id: Optional[str]):
        if not order_id or not self.clob or DRY_RUN or (not LIVE_CONFIRM):
            return
        try:
            self.clob.cancel(order_id)
        except Exception as e:
            log.warning(f"[LIVE] cancel failed id={order_id}: {e}")

    def live_post_limit_buy(self, token: str, price: float, shares: float) -> Optional[str]:
        if not self.clob or DRY_RUN:
            return None
        if not LIVE_CONFIRM:
            log.warning("[LIVE BLOCKED] DRY_RUN=False 但 LIVE_CONFIRM=False：不会真实下单。")
            return None

        try:
            try:
                args = OrderArgs(token_id=token, price=float(price), size=float(shares), side=BUY, negrisk=POLY_NEGRISK)
            except TypeError:
                args = OrderArgs(token_id=token, price=float(price), size=float(shares), side=BUY)

            signed = self.clob.create_order(args)
            resp = self.clob.post_order(signed, OrderType.GTC)

            order_id = None
            if isinstance(resp, dict):
                order_id = (
                    resp.get("orderID") or resp.get("id") or resp.get("order_id") or
                    resp.get("orderHash") or resp.get("order_hash")
                )
            return order_id
        except Exception as e:
            log.exception(f"[LIVE] post_order failed: {e}")
            return None

    # ---------- main loop ----------
    def run(self):
        log.info("15min Polymarket complete-set LONG-ONLY bot started in %s mode.", "DRY-RUN" if DRY_RUN else "LIVE")
        log.info("START_CASH=%.2f", START_CASH)
        if DRY_RUN:
            log.warning("dry_run 模式：当前只做模拟（不会真下单）。")
        else:
            if not LIVE_CONFIRM:
                log.warning("LIVE 模式但 LIVE_CONFIRM=False：不会真实下单（会被挡住）。")

        while True:
            try:
                self.loop_once()
                time.sleep(LOOP_SECONDS)
            except KeyboardInterrupt:
                log.info("Stopped by user.")
                return
            except Exception as e:
                log.exception(f"Loop error: {e}")
                time.sleep(2)

    def loop_once(self):
        self.loop_i += 1

        if self.loop_i % DISCOVER_EVERY_LOOPS == 1 or not self.markets:
            self.markets = discover_current_round()
            for m in self.markets:
                self.epoch_keys.add(m.start_ts)

        self.purge_stale_orders()
        self.simulate_maker_fills()

        for m in self.markets:
            self.try_place_complete_set(m)

        self.sanity_check()
        self.print_state()

        if STOP_AFTER_N_ORDERS > 0 and self.order_actions >= STOP_AFTER_N_ORDERS:
            log.info("Reached STOP_AFTER_N_ORDERS=%d (order_actions=%d). Exiting.", STOP_AFTER_N_ORDERS, self.order_actions)
            raise KeyboardInterrupt

    def sanity_check(self):
        # dry-run only; live doesn't update fills here
        total = self.state.cash + self.state.spent
        if abs(total - START_CASH) > 1e-6:
            log.warning("[SANITY] cash+spent=%.2f != START_CASH=%.2f (delta=%.2f)", total, START_CASH, total - START_CASH)

    def purge_stale_orders(self):
        now = now_ts()
        to_del = []
        for tok, o in self.state.open_orders.items():
            if now - o.created_ts > ORDER_TTL_SEC:
                to_del.append(tok)
        for tok in to_del:
            o = self.state.open_orders.get(tok)
            if (not DRY_RUN) and LIVE_CONFIRM and o and o.order_id:
                self.live_cancel(o.order_id)
            if tok in self.state.open_orders:
                del self.state.open_orders[tok]

        if len(self.state.open_orders) > MAX_OPEN_ORDERS:
            items = sorted(self.state.open_orders.items(), key=lambda kv: kv[1].created_ts)
            for tok, _ in items[: len(items) - MAX_OPEN_ORDERS]:
                o = self.state.open_orders.get(tok)
                if (not DRY_RUN) and LIVE_CONFIRM and o and o.order_id:
                    self.live_cancel(o.order_id)
                if tok in self.state.open_orders:
                    del self.state.open_orders[tok]

    # ---------- anti-spam upsert (integer shares + min shares + cooldown + delta) ----------
    def upsert_limit_buy(self, token: str, price: float, usd: float, note: str):
        if usd <= 0 or price <= 0:
            return

        # integer shares sizing
        if INTEGER_SHARES:
            shares = float(math.floor(usd / price))
        else:
            shares = float(usd / price)

        if shares < float(MIN_SHARES_PER_ORDER):
            return

        new_notional = shares * price
        if not self.state.can_reserve(new_notional):
            return

        existing = self.state.open_orders.get(token)
        now = now_ts()

        # --- Replace path ---
        if existing:
            last_ts = existing.last_update_ts or existing.created_ts
            if (now - last_ts) < MIN_REQUOTE_SEC:
                return
            if abs(existing.price - price) < MIN_REPRICE_DELTA:
                return

            if DRY_RUN:
                self.state.open_orders[token] = LimitOrder(
                    token=token,
                    price=price,
                    shares=shares,
                    created_ts=now,
                    filled=0.0,
                    last_update_ts=now,
                    order_id=None,
                )
                self.order_actions += 1
                log.info(f"{note} REPLACE LIMIT BUY {shares:.0f} @ {price:.4f} token={token} (usd≈{new_notional:.2f})")
                return

            # LIVE replace: cancel+post only when throttle conditions met
            if not LIVE_CONFIRM:
                log.warning("[LIVE BLOCKED] DRY_RUN=False 但 LIVE_CONFIRM=False：不会真实下单。")
                return

            if existing.order_id:
                self.live_cancel(existing.order_id)

            order_id = self.live_post_limit_buy(token, price, shares)
            if order_id is None:
                return

            self.state.open_orders[token] = LimitOrder(
                token=token,
                price=price,
                shares=shares,
                created_ts=now,
                filled=0.0,
                last_update_ts=now,
                order_id=order_id,
            )
            self.order_actions += 1
            log.info(f"[LIVE] {note} REPLACE LIMIT BUY {shares:.0f} @ {price:.4f} token={token} order_id={order_id} (usd≈{new_notional:.2f})")
            return

        # --- New order path ---
        if DRY_RUN:
            self.state.open_orders[token] = LimitOrder(
                token=token,
                price=price,
                shares=shares,
                created_ts=now,
                filled=0.0,
                last_update_ts=now,
                order_id=None,
            )
            self.order_actions += 1
            log.info(f"{note} LIMIT BUY {shares:.0f} @ {price:.4f} token={token} (usd≈{new_notional:.2f})")
            return

        if not LIVE_CONFIRM:
            log.warning("[LIVE BLOCKED] DRY_RUN=False 但 LIVE_CONFIRM=False：不会真实下单。")
            return

        order_id = self.live_post_limit_buy(token, price, shares)
        if order_id is None:
            return

        self.state.open_orders[token] = LimitOrder(
            token=token,
            price=price,
            shares=shares,
            created_ts=now,
            filled=0.0,
            last_update_ts=now,
            order_id=order_id,
        )
        self.order_actions += 1
        log.info(f"[LIVE] {note} NEW LIMIT BUY {shares:.0f} @ {price:.4f} token={token} order_id={order_id} (usd≈{new_notional:.2f})")

    # ---------- DRY fills ----------
    def simulate_maker_fills(self):
        if not DRY_RUN:
            return

        for tok, o in list(self.state.open_orders.items()):
            book = get_book(tok)
            if not book:
                continue
            ba = best_bid_ask(book)
            if not ba:
                continue
            best_bid, _, best_ask, _ = ba

            remaining = o.shares - o.filled
            if remaining <= 1e-9:
                del self.state.open_orders[tok]
                continue

            if o.price >= best_ask:
                fill_qty = remaining
                cost = fill_qty * best_ask
                if self.state.can_spend(cost):
                    o.filled += fill_qty
                    self.state.cost(cost)
                    self.state.add_pos(tok, fill_qty)
                    log.info(f"[DRY-RUN FILL] BUY {fill_qty:.4f} @ {best_ask:.4f} token={tok} | cash={self.state.cash:.2f}")
                    del self.state.open_orders[tok]
                continue

            if o.price >= best_bid - 1e-12:
                fill_qty = max(DRYRUN_MAKER_MIN_FILL_SHARES, remaining * DRYRUN_MAKER_FILL_RATE)
                fill_qty = min(fill_qty, remaining)
                cost = fill_qty * o.price
                if self.state.can_spend(cost):
                    o.filled += fill_qty
                    self.state.cost(cost)
                    self.state.add_pos(tok, fill_qty)
                    log.info(f"[DRY-RUN MAKER FILL] BUY {fill_qty:.4f} @ {o.price:.4f} token={tok} | cash={self.state.cash:.2f}")
                    if o.filled >= o.shares - 1e-9:
                        del self.state.open_orders[tok]

    # ---------- strategy ----------
    def _maybe_log_nobook(self, m: MarketInfo, side_name: str, tok: str, book: Dict[str, Any]):
        now = now_ts()
        last = self._last_nobook_log.get(tok, 0)
        if now - last < NOBOOK_LOG_COOLDOWN_SEC:
            return
        bids = book.get("bids") or []
        asks = book.get("asks") or []
        log.info(f"[NOBOOK] {m.slug} {side_name} token={tok} bids={len(bids)} asks={len(asks)} (need both to quote)")
        self._last_nobook_log[tok] = now

    def try_place_complete_set(self, m: MarketInfo):
        mid = binance_mid(m.underlying)
        if mid is None:
            return

        up_book = get_book(m.up_token)
        dn_book = get_book(m.down_token)
        if not up_book or not dn_book:
            return

        up_ba = best_bid_ask(up_book)
        dn_ba = best_bid_ask(dn_book)

        if not up_ba:
            self._maybe_log_nobook(m, "UP", m.up_token, up_book)
        if not dn_ba:
            self._maybe_log_nobook(m, "DOWN", m.down_token, dn_book)
        if not up_ba or not dn_ba:
            return

        up_bid, _, up_ask, _ = up_ba
        dn_bid, _, dn_ask, _ = dn_ba

        up_spread = up_ask - up_bid
        dn_spread = dn_ask - dn_bid

        if up_spread > SPREAD_TOL or dn_spread > SPREAD_TOL:
            log.info(
                f"Spread too wide for {m.slug}: "
                f"up_bid/ask={up_bid:.4f}/{up_ask:.4f} (spr={up_spread:.4f}), "
                f"dn_bid/ask={dn_bid:.4f}/{dn_ask:.4f} (spr={dn_spread:.4f})"
            )
            if not ALLOW_WIDE_SPREAD_TAKER:
                return

        target_total = 1.0 - COMPLETESET_EDGE - FEE_BUFFER

        # default maker targets: shade inside spread near bid
        up_target = clamp(min(up_bid + TICK, up_ask - TICK), MIN_PRICE, MAX_PRICE)
        dn_target = clamp(min(dn_bid + TICK, dn_ask - TICK), MIN_PRICE, MAX_PRICE)

        # if allow taker in wide spread, use asks BUT only if ask-sum is still good
        if (up_spread > SPREAD_TOL or dn_spread > SPREAD_TOL) and ALLOW_WIDE_SPREAD_TAKER:
            if (up_ask + dn_ask) <= target_total:
                up_target = clamp(up_ask, MIN_PRICE, MAX_PRICE)
                dn_target = clamp(dn_ask, MIN_PRICE, MAX_PRICE)
            else:
                return

        # enforce sum constraint (scale down if needed)
        if up_target + dn_target > target_total:
            up_mid = (up_bid + up_ask) / 2.0
            dn_mid = (dn_bid + dn_ask) / 2.0
            w_up = up_mid / max(up_mid + dn_mid, 1e-9)
            up_target = clamp(min(up_target, target_total * w_up), MIN_PRICE, MAX_PRICE)
            dn_target = clamp(min(dn_target, target_total - up_target), MIN_PRICE, MAX_PRICE)

        maker_sum = up_target + dn_target
        if maker_sum > target_total or maker_sum <= 0:
            return

        # spend caps (virtual control)
        if self.state.spent >= MAX_TOTAL_USD or self.state.cash <= 1:
            return

        # --- 每个 market 的名义金额上限 (MAX_USD_PER_MARKET) ---
        # 已经挂在这个 15 分钟盘上的未成交名义金额
        existing_notional = self.market_open_notional(m)
        # 本次计划新挂的金额：UP + DOWN 各一笔 PROBE_USD，
        # 实际会因为整数 shares 向下取整，不会超过这个估算值
        planned_notional = 2.0 * PROBE_USD

        if existing_notional + planned_notional > MAX_USD_PER_MARKET:
            log.info(
                "[SKIP] %s open_notional=%.2f + planned≈%.2f > per-market cap=%.2f，跳过本轮下单",
                m.slug,
                existing_notional,
                planned_notional,
                MAX_USD_PER_MARKET,
            )
            return

        # 通过 per-market 限制后，再真正尝试挂单
        self.upsert_limit_buy(m.up_token, up_target, PROBE_USD, note=f"[MAKER PROBE] {m.slug} UP")
        self.upsert_limit_buy(m.down_token, dn_target, PROBE_USD, note=f"[MAKER PROBE] {m.slug} DOWN")

        # low-frequency debug print
        if (self.loop_i % DEBUG_BOOK_EVERY_LOOPS) == 0:
            log.info(
                f"{m.slug} | binance_mid={mid:.2f} | "
                f"targets up={up_target:.4f} dn={dn_target:.4f} sum={maker_sum:.4f} target_total={target_total:.4f}"
            )

    def market_open_notional(self, m: MarketInfo) -> float:
        """
        估算当前市场(一个 15 分钟盘，对应一个 slug) 上挂着的未成交买单总名义金额。
        这里只统计这个 market 的 up_token 和 down_token 两边的剩余挂单。
        """
        total = 0.0
        for tok in (m.up_token, m.down_token):
            o = self.state.open_orders.get(tok)
            if not o:
                continue
            remaining = max(0.0, o.shares - o.filled)
            total += remaining * o.price
        return total


    def print_state(self):
        reserved = self.state.reserved_open()
        log.info(
            "[STATE] cash=%.2f spent=%.2f reserved_open=%.2f positions=%d open_orders=%d epoch_keys=%d order_actions=%d",
            self.state.cash,
            self.state.spent,
            reserved,
            len(self.state.pos),
            len(self.state.open_orders),
            len(self.epoch_keys),
            self.order_actions,
        )

def main():
    bot = CompleteSetMakerBot()
    bot.run()

if __name__ == "__main__":
    main()
