#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
15m Polymarket Up/Down: LONG-ONLY Hybrid Bot
- Primary: build COMPLETE SETS (buy UP + buy DOWN) at total cost < 1 (via maker bids)
- Secondary: small single-leg probes when one side looks underpriced vs a rough Binance-based probability model
- DRY_RUN supported (default True)
"""

import time
import json
import math
import logging
import datetime
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

import requests


# =========================
# ✅ CONFIG (all in code)
# =========================
DRY_RUN: bool = True

# Polymarket APIs
GAMMA_API = "https://gamma-api.polymarket.com"
CLOB_API = "https://clob.polymarket.com"

# Binance endpoints
BINANCE_API = "https://api.binance.com"

# Assets to trade (slug prefix + binance symbol mapping)
ASSETS = [
    ("btc", "BTCUSDT"),
    ("eth", "ETHUSDT"),
    ("sol", "SOLUSDT"),
    ("xrp", "XRPUSDT"),
]

# Loop cadence
LOOP_SECONDS = 2.0
DISCOVER_EVERY_LOOPS = 10  # refresh market metadata periodically

# Filters / execution
SPREAD_TOL = 0.03          # skip if (ask - bid) > this, because too illiquid
TICK = 0.01               # price increment for maker shading
MIN_PRICE = 0.01
MAX_PRICE = 0.99

# Complete-set parameters
COMPLETESET_EDGE = 0.005  # want (up_bid + down_bid) <= 1 - COMPLETESET_EDGE
PROBE_USD = 50.0          # small probe per leg when placing maker bids
MAX_USD_PER_MARKET = 800.0
MAX_TOTAL_USD = 4000.0

# Single-leg probe parameters (directional)
ENABLE_SINGLE_LEG = True
SINGLE_EDGE = 0.03        # buy if (p_fair - ask) >= SINGLE_EDGE
SINGLE_PROBE_USD = 50.0
MAX_UNHEDGED_USD = 300.0  # cap directional exposure

# Vol / probability model
KLINES_INTERVAL = "1m"
KLINES_LIMIT = 60         # last 60 minutes
MIN_SIGMA = 1e-6

# Fees / safety buffer (rough)
FEE_BUFFER = 0.002        # conservative buffer for fees/slippage (adjust to your reality)

# Initial cash (virtual)
START_CASH = 4000.0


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
    """
    Gamma often returns outcomes/clobTokenIds as JSON string.
    Turn '["Up","Down"]' -> ["Up","Down"]
    """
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
    market_id: Optional[str]
    up_token: str
    down_token: str
    underlying: str
    start_ts: int


def get_gamma_market_by_slug(slug: str) -> Optional[Dict[str, Any]]:
    # Gamma supports /markets/slug/{slug}
    url = f"{GAMMA_API}/markets/slug/{slug}"
    try:
        return http_get(url, timeout=10.0)
    except Exception as e:
        log.warning(f"[GAMMA] slug fetch failed: {slug} | {e}")
        return None


def resolve_up_down_tokens(m: Dict[str, Any]) -> Optional[Tuple[str, str]]:
    """
    Robust mapping of UP/DOWN to clob token ids.
    Works with:
      - outcomes as JSON string
      - clobTokenIds as JSON string
      - tokens list objects
    """
    outcomes = maybe_json_list(m.get("outcomes"))
    clob_ids = maybe_json_list(m.get("clobTokenIds"))
    tokens = m.get("tokens")

    # Case 1: tokens objects with outcome/name + clobTokenId
    if isinstance(tokens, list) and tokens:
        up = None
        down = None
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

    # Case 2: outcomes + clobTokenIds are parallel arrays
    if isinstance(outcomes, list) and isinstance(clob_ids, list) and len(outcomes) == len(clob_ids) and len(outcomes) >= 2:
        up = None
        down = None
        for o, tid in zip(outcomes, clob_ids):
            name = str(o).lower()
            if "up" in name:
                up = str(tid)
            if "down" in name:
                down = str(tid)
        if up and down:
            return up, down

    # Fallback: sometimes outcomes are ["Yes","No"] but market title implies Up/Down ordering.
    # For *-updown-* markets, we assume 2 outcomes and take index 0/1.
    if isinstance(clob_ids, list) and len(clob_ids) >= 2:
        return str(clob_ids[0]), str(clob_ids[1])

    return None


def discover_current_round() -> List[MarketInfo]:
    """
    For each asset, compute current 15m slug and fetch market metadata.
    """
    start = floor_to_15m(now_ts())
    infos: List[MarketInfo] = []

    for prefix, symbol in ASSETS:
        slug = f"{prefix}-updown-15m-{start}"
        m = get_gamma_market_by_slug(slug)
        if not m:
            continue

        pair = resolve_up_down_tokens(m)
        if not pair:
            outcomes = m.get("outcomes")
            log.warning(f"Could not resolve Up/Down tokens for {slug} (outcomes type={type(outcomes).__name__}).")
            continue

        up_token, down_token = pair
        infos.append(
            MarketInfo(
                slug=slug,
                market_id=str(m.get("id") or m.get("market_id") or ""),
                up_token=up_token,
                down_token=down_token,
                underlying=symbol,
                start_ts=start,
            )
        )
    return infos


# =========================
# Orderbook parsing
# =========================
def get_book(token_id: str) -> Optional[Dict[str, Any]]:
    url = f"{CLOB_API}/book"
    try:
        return http_get(url, params={"token_id": token_id}, timeout=10.0)
    except Exception as e:
        log.warning(f"[BOOK] token_id={token_id} fetch failed: {e}")
        return None


def parse_level(level: Any) -> Optional[Tuple[float, float]]:
    """
    Supports:
      - {"price":"0.06","size":"123"}
      - ["0.06","123"]
      - (0.06, 123)
    """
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
    """
    Returns: bid, bid_size, ask, ask_size
    """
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
# Binance model (rough)
# =========================
def binance_mid(symbol: str) -> Optional[float]:
    url = f"{BINANCE_API}/api/v3/ticker/bookTicker"
    try:
        j = http_get(url, params={"symbol": symbol}, timeout=10.0)
        bid = safe_float(j.get("bidPrice"))
        ask = safe_float(j.get("askPrice"))
        if bid is None or ask is None:
            return None
        return (bid + ask) / 2.0
    except Exception:
        return None


def binance_vol_sigma_per_s(symbol: str) -> Optional[float]:
    """
    Estimate sigma (stdev of log returns) per sqrt(second) using recent klines.
    """
    url = f"{BINANCE_API}/api/v3/klines"
    try:
        kl = http_get(url, params={"symbol": symbol, "interval": KLINES_INTERVAL, "limit": KLINES_LIMIT}, timeout=10.0)
        closes = []
        for row in kl:
            # row[4] close
            c = safe_float(row[4])
            if c:
                closes.append(c)
        if len(closes) < 10:
            return None
        rets = []
        for i in range(1, len(closes)):
            rets.append(math.log(closes[i] / closes[i - 1]))
        st = float(_stdev(rets))
        # interval=1m => sqrt(60s)
        sigma_per_sqrt_s = st / math.sqrt(60.0)
        return max(sigma_per_sqrt_s, MIN_SIGMA)
    except Exception:
        return None


def _stdev(x: List[float]) -> float:
    if len(x) < 2:
        return 0.0
    m = sum(x) / len(x)
    v = sum((a - m) ** 2 for a in x) / (len(x) - 1)
    return math.sqrt(max(v, 0.0))


def norm_cdf(z: float) -> float:
    # Approx CDF using erf
    return 0.5 * (1.0 + math.erf(z / math.sqrt(2.0)))


def fair_prob_up(start_price: float, now_price: float, sigma_per_sqrt_s: float, t_remain_s: float) -> float:
    """
    Very rough: assume log-return from now -> end is Normal(0, sigma^2 * t).
    P(end > start) = P(log(end/now) > log(start/now)).
    """
    if t_remain_s <= 1:
        return 0.5
    sig = max(sigma_per_sqrt_s * math.sqrt(t_remain_s), MIN_SIGMA)
    thresh = math.log(start_price / now_price)  # need end/now > start/now
    # If X ~ N(0, sig^2): P(X > thresh) = 1 - Phi(thresh/sig)
    z = thresh / sig
    p = 1.0 - norm_cdf(z)
    return clamp(p, 0.01, 0.99)


# =========================
# Virtual execution state
# =========================
@dataclass
class LimitOrder:
    token: str
    price: float
    shares: float
    created_ts: int
    filled: float = 0.0


@dataclass
class VirtualState:
    cash: float = START_CASH
    spent: float = 0.0
    # positions in shares per token_id
    pos: Dict[str, float] = field(default_factory=dict)
    open_orders: List[LimitOrder] = field(default_factory=list)

    def position(self, token: str) -> float:
        return float(self.pos.get(token, 0.0))

    def add_pos(self, token: str, shares: float):
        self.pos[token] = self.position(token) + shares

    def cost(self, usd: float):
        self.cash -= usd
        self.spent += usd

    def can_spend(self, usd: float) -> bool:
        return (self.cash - usd) >= -1e-9


# =========================
# Bot
# =========================
class HybridLongOnlyBot:
    def __init__(self):
        self.state = VirtualState()
        self.markets: List[MarketInfo] = []
        self.loop_i = 0

    def run(self):
        log.info("15min Polymarket LONG-ONLY hybrid bot started in %s mode.", "DRY-RUN" if DRY_RUN else "LIVE")
        if DRY_RUN:
            log.warning("dry_run 模式或未配置私钥，当前只做模拟（不会真下单）。")

        try:
            while True:
                self.loop_once()
                time.sleep(LOOP_SECONDS)
        except KeyboardInterrupt:
            log.info("Stopped by user.")

    def loop_once(self):
        self.loop_i += 1

        if self.loop_i % DISCOVER_EVERY_LOOPS == 1 or not self.markets:
            self.markets = discover_current_round()

        # update fill simulation for existing open orders
        self.simulate_limit_fills()

        # trade logic
        for m in self.markets:
            self.try_market(m)

        self.print_virtual()

    def simulate_limit_fills(self):
        """
        DRY_RUN fill model:
        - We only fill a BUY limit if it crosses the current best ask (price >= ask).
        - This is conservative (real maker fills can happen without crossing).
        """
        if not DRY_RUN:
            return

        still_open: List[LimitOrder] = []
        for o in self.state.open_orders:
            book = get_book(o.token)
            if not book:
                still_open.append(o)
                continue
            ba = best_bid_ask(book)
            if not ba:
                still_open.append(o)
                continue
            _, _, ask, _ = ba
            if o.price >= ask and o.filled < o.shares:
                fill_qty = o.shares - o.filled
                cost = fill_qty * ask
                if self.state.can_spend(cost):
                    o.filled += fill_qty
                    self.state.cost(cost)
                    self.state.add_pos(o.token, fill_qty)
                    log.info(f"[DRY-RUN FILL] BUY {fill_qty:.4f} @ {ask:.4f} token={o.token} | cash={self.state.cash:.2f}")
                else:
                    still_open.append(o)
            else:
                still_open.append(o)

        self.state.open_orders = still_open

    def try_market(self, m: MarketInfo):
        # Need Binance start price (= price at window start). We approximate with "price at start" = price at first time we see market.
        # For better accuracy you can store a per-market start price from Binance at m.start_ts. Here we approximate quickly.
        now_mid = binance_mid(m.underlying)
        if now_mid is None:
            return

        # crude start price proxy: use Binance mid at first encounter of this round
        start_key = f"start:{m.slug}"
        if not hasattr(self, "_start_price"):
            self._start_price = {}
        if start_key not in self._start_price:
            self._start_price[start_key] = now_mid
        start_price = self._start_price[start_key]

        # Remaining time
        t_end = m.start_ts + 900
        t_rem = max(0, t_end - now_ts())

        # books
        up_book = get_book(m.up_token)
        dn_book = get_book(m.down_token)
        if not up_book or not dn_book:
            return

        up_ba = best_bid_ask(up_book)
        dn_ba = best_bid_ask(dn_book)
        if not up_ba or not dn_ba:
            return

        up_bid, up_bid_sz, up_ask, up_ask_sz = up_ba
        dn_bid, dn_bid_sz, dn_ask, dn_ask_sz = dn_ba

        up_spread = up_ask - up_bid
        dn_spread = dn_ask - dn_bid

        if up_spread > SPREAD_TOL or dn_spread > SPREAD_TOL:
            log.info(
                f"Spread too wide for {m.slug}: "
                f"up_bid/ask={up_bid:.4f}/{up_ask:.4f} (spr={up_spread:.4f}), "
                f"dn_bid/ask={dn_bid:.4f}/{dn_ask:.4f} (spr={dn_spread:.4f})"
            )
            return

        # ===== Strategy 1: TAKER complete set if immediate asks are cheap enough
        taker_cost = up_ask + dn_ask + FEE_BUFFER
        if taker_cost <= 1.0 - COMPLETESET_EDGE:
            usd = min(MAX_USD_PER_MARKET, self.state.cash, MAX_TOTAL_USD - self.state.spent)
            if usd >= 10:
                shares = usd / taker_cost
                # execute buy both legs at asks
                self.buy_taker(m.up_token, up_ask, shares, tag=f"[TAKER COMPLETE] {m.slug} UP")
                self.buy_taker(m.down_token, dn_ask, shares, tag=f"[TAKER COMPLETE] {m.slug} DOWN")
                log.info(f"[TAKER COMPLETE] {m.slug} cost≈{taker_cost:.4f} shares≈{shares:.4f}")
            return

        # ===== Strategy 2: MAKER complete-set attempt (bid on both legs so sum < 1)
        target_total = 1.0 - COMPLETESET_EDGE - FEE_BUFFER
        # pick target bids inside spread
        up_target = clamp(min(up_bid + TICK, up_ask - TICK), MIN_PRICE, MAX_PRICE)
        dn_target = clamp(min(dn_bid + TICK, dn_ask - TICK), MIN_PRICE, MAX_PRICE)

        # If sum too high, shade them down to fit within target_total
        if up_target + dn_target > target_total:
            # allocate budget according to mid prices as a proxy
            up_mid = (up_bid + up_ask) / 2.0
            dn_mid = (dn_bid + dn_ask) / 2.0
            w_up = up_mid / max(up_mid + dn_mid, 1e-9)
            up_target = clamp(min(up_target, target_total * w_up), MIN_PRICE, MAX_PRICE)
            dn_target = clamp(min(dn_target, target_total - up_target), MIN_PRICE, MAX_PRICE)

        maker_sum = up_target + dn_target

        if maker_sum <= target_total and maker_sum > 0:
            # place small probes as maker bids
            self.place_buy_limit(m.up_token, up_target, PROBE_USD, note=f"[MAKER PROBE] {m.slug} UP")
            self.place_buy_limit(m.down_token, dn_target, PROBE_USD, note=f"[MAKER PROBE] {m.slug} DOWN")
            log.info(
                f"{m.slug} | binance_mid={now_mid:.2f} | "
                f"MAKER targets up={up_target:.4f} dn={dn_target:.4f} sum={maker_sum:.4f} target_total={target_total:.4f}"
            )
            return

        # ===== Strategy 3: Single-leg probe if looks underpriced (Trader A style)
        if not ENABLE_SINGLE_LEG:
            return

        # directional risk guard
        unhedged_usd = self.estimate_unhedged_usd()
        if unhedged_usd >= MAX_UNHEDGED_USD:
            return

        sigma = binance_vol_sigma_per_s(m.underlying)
        if sigma is None:
            return

        p_up = fair_prob_up(start_price, now_mid, sigma, t_rem)
        p_dn = 1.0 - p_up

        # edges using asks (taker)
        edge_up = p_up - up_ask - FEE_BUFFER
        edge_dn = p_dn - dn_ask - FEE_BUFFER

        # pick better
        if edge_up >= SINGLE_EDGE or edge_dn >= SINGLE_EDGE:
            if edge_up >= edge_dn:
                self.buy_taker_probe(m.up_token, up_ask, SINGLE_PROBE_USD, tag=f"[SINGLE PROBE] {m.slug} UP edge={edge_up:.3f} p={p_up:.3f}")
            else:
                self.buy_taker_probe(m.down_token, dn_ask, SINGLE_PROBE_USD, tag=f"[SINGLE PROBE] {m.slug} DOWN edge={edge_dn:.3f} p={p_dn:.3f}")

            log.info(
                f"[SINGLE] {m.slug} start={start_price:.2f} now={now_mid:.2f} rem={t_rem}s "
                f"p_up={p_up:.3f} up_ask={up_ask:.3f} edge_up={edge_up:.3f} | "
                f"p_dn={p_dn:.3f} dn_ask={dn_ask:.3f} edge_dn={edge_dn:.3f}"
            )

    def buy_taker(self, token: str, price: float, shares: float, tag: str = ""):
        usd = shares * price
        if not self.state.can_spend(usd):
            return
        # DRY_RUN assumes fill at ask
        self.state.cost(usd)
        self.state.add_pos(token, shares)
        log.info(f"{tag} BUY {shares:.4f} @ {price:.4f} token={token} usd={usd:.2f}")

    def buy_taker_probe(self, token: str, price: float, usd: float, tag: str = ""):
        if usd < 1:
            return
        if not self.state.can_spend(usd):
            return
        shares = usd / price
        self.buy_taker(token, price, shares, tag=tag)

    def place_buy_limit(self, token: str, price: float, usd: float, note: str = ""):
        if usd < 1:
            return
        if price <= 0:
            return
        if (self.state.spent >= MAX_TOTAL_USD) or (self.state.cash <= 1):
            return
        shares = usd / price
        # just record order; DRY_RUN fills only if crosses ask later
        self.state.open_orders.append(LimitOrder(token=token, price=price, shares=shares, created_ts=now_ts()))
        log.info(f"{note} LIMIT BUY {shares:.4f} @ {price:.4f} token={token} (usd≈{usd:.2f})")

    def estimate_unhedged_usd(self) -> float:
        # crude: treat all positions as unhedged (we don't know which pairs match without market mapping)
        # Better: track per-market up/down token pairing; for now keep it conservative.
        total = 0.0
        for tok, sh in self.state.pos.items():
            # approximate mark at 0.5
            total += sh * 0.5
        return total

    def print_virtual(self):
        # approximate complete sets if we can pair per market token ids: here just show totals
        log.info(f"[VIRTUAL] cash={self.state.cash:.2f} spent={self.state.spent:.2f} positions={len(self.state.pos)} open_orders={len(self.state.open_orders)}")


def main():
    bot = HybridLongOnlyBot()
    bot.run()


if __name__ == "__main__":
    main()
