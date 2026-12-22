import os
import time
import requests
from datetime import datetime, timedelta, timezone
import json
from zoneinfo import ZoneInfo
from typing import Dict, List, Tuple, Optional

from py_clob_client.client import ClobClient
from py_clob_client.clob_types import OrderArgs, OrderType
from py_clob_client.order_builder.constants import BUY, SELL


class SequentialMarketMaker:
    """Sequential market maker that places one side first and waits for the other side
    to move into a profitable range, then completes the hedge.

    This implementation follows the provided core logic but wraps it into a reusable
    module and provides safer configuration and runtime checks.
    """

    def __init__(
        self,
        clob_client: ClobClient,
        min_profit_threshold: float = 0.02,
        order_size: float = 10.0,
        expiry_seconds: int = 300,
        simulate: bool = False,
    ):
        self.client = clob_client
        self.pending_orders: Dict[str, Dict] = {}
        self.completed_hedges: List[Dict] = []
        self.min_profit_threshold = min_profit_threshold
        self.order_size = order_size
        self.expiry_seconds = expiry_seconds
        self.simulate = simulate

    # --- Data fetching ---
    def get_15min_markets(self) -> List[Dict]:
        query = """
        {
          markets(where: { status: "Active", question_contains: "15" }, first: 40) {
            id
            question
            outcomes { id outcome price }
          }
        }
        """

        try:
            resp = requests.post(
                "https://api.thegraph.com/subgraphs/name/polymarket/matic-mainnet",
                json={"query": query},
                timeout=10,
            )
            resp.raise_for_status()
            data = resp.json()
            markets: List[Dict] = []

            for m in data.get("data", {}).get("markets", []):
                market_info = {"market_id": m["id"], "question": m.get("question", ""), "tokens": {}}
                for o in m.get("outcomes", []):
                    outcome = o.get("outcome")
                    if outcome in ("Yes", "YES", "0"):
                        market_info["tokens"]["yes"] = o.get("id")
                        market_info["yes_price"] = float(o.get("price", 0.0))
                    elif outcome in ("No", "NO", "1"):
                        market_info["tokens"]["no"] = o.get("id")
                        market_info["no_price"] = float(o.get("price", 0.0))

                if "yes" in market_info["tokens"] and "no" in market_info["tokens"]:
                    markets.append(market_info)

            return markets

        except Exception as e:
            print(f"Error fetching markets: {e}")
            return []

    def get_binance_btc_signal(self) -> Tuple[str, float]:
        try:
            # Latest price
            p_resp = requests.get("https://api.binance.com/api/v3/ticker/price?symbol=BTCUSDT", timeout=5)
            p_resp.raise_for_status()
            price = float(p_resp.json().get("price", 0.0))

            # 24h stats include price change percent which we use for a simple signal
            s_resp = requests.get("https://api.binance.com/api/v3/ticker/24hr?symbol=BTCUSDT", timeout=5)
            s_resp.raise_for_status()
            stats = s_resp.json()
            pct = float(stats.get("priceChangePercent", 0.0))

            # Thresholds (tweak for sensitivity)
            if pct >= 0.5:
                sig = "BULLISH"
            elif pct <= -0.5:
                sig = "BEARISH"
            else:
                sig = "NEUTRAL"

            return sig, price
        except Exception as e:
            print(f"Binance signal error: {e}")
            return "NEUTRAL", 0.0

    # --- Gamma API helpers (to get clob token ids and endDate) ---
    def fetch_gamma_events(self, limit: int = 50, offset: int = 0):
        url = f"https://gamma-api.polymarket.com/events?order=id&ascending=false&closed=false&limit={limit}&offset={offset}"
        r = requests.get(url, timeout=10)
        r.raise_for_status()
        return r.json()

    def fetch_market_detail(self, market_id: str) -> Dict:
        url = f"https://gamma-api.polymarket.com/markets/{market_id}"
        r = requests.get(url, timeout=10)
        r.raise_for_status()
        return r.json()

    def get_15min_markets_gamma(self, sample_limit: int = 100) -> List[Dict]:
        """Fetch recent markets from Gamma API and return markets whose slug contains '15m'.

        Each market returned will include `tokens` mapping: {'yes': token_id, 'no': token_id},
        and `yes_price`/`no_price` where available (from `outcomePrices` or default 0.5).
        """
        markets_out: List[Dict] = []
        data = self.fetch_gamma_events(limit=sample_limit, offset=0)
        events = data if isinstance(data, list) else data.get('events') or []

        for ev in events:
            for m in (ev.get('markets') or []):
                slug = (m.get('slug') or m.get('question') or '').lower()
                if '15m' in slug or '15-min' in slug or '15 minute' in slug:
                    # Build tokens from clobTokenIds when present
                    outcomes = m.get('outcomes') or []
                    # outcomes can be list of strings or dicts; get labels
                    labels = []
                    if isinstance(outcomes, str):
                        try:
                            outcomes = json.loads(outcomes)
                        except Exception:
                            outcomes = [outcomes]
                    for o in outcomes:
                        labels.append(o.get('name') if isinstance(o, dict) else str(o))

                    raw_clob = m.get('clobTokenIds') or m.get('clob_token_ids') or m.get('clobIds')
                    clob_ids = []
                    if isinstance(raw_clob, str):
                        try:
                            clob_ids = json.loads(raw_clob)
                        except Exception:
                            clob_ids = []
                    elif isinstance(raw_clob, list):
                        clob_ids = raw_clob

                    # Map labels to clob token ids
                    tokens = {}
                    if len(clob_ids) >= 2 and len(labels) >= 2:
                        # assume labels[0] corresponds to first token id
                        # common naming: Up/Yes at index 0, Down/No at index 1
                        tokens['yes'] = clob_ids[0]
                        tokens['no'] = clob_ids[1]
                    else:
                        # if we don't have clob ids here, try fetching market detail
                        try:
                            det = self.fetch_market_detail(m.get('id'))
                            cid = det.get('clobTokenIds') or det.get('clob_token_ids') or det.get('clobIds')
                            if isinstance(cid, str):
                                try:
                                    cid = json.loads(cid)
                                except Exception:
                                    cid = []
                            if isinstance(cid, list) and len(cid) >= 2:
                                tokens['yes'] = cid[0]
                                tokens['no'] = cid[1]
                        except Exception:
                            pass

                    # get prices if available
                    yes_price = None
                    no_price = None
                    if isinstance(m.get('outcomePrices'), list) and len(m.get('outcomePrices')) >= 2:
                        try:
                            yes_price = float(m.get('outcomePrices')[0])
                            no_price = float(m.get('outcomePrices')[1])
                        except Exception:
                            yes_price = None
                    # fallback to 0.5
                    market_info = {
                        'market_id': str(m.get('id')),
                        'question': m.get('question') or m.get('slug') or ev.get('title') or '',
                        'tokens': tokens,
                        'yes_price': yes_price if yes_price is not None else 0.5,
                        'no_price': no_price if no_price is not None else 0.5,
                        'endDate': m.get('endDate') or ev.get('endDate')
                    }
                    markets_out.append(market_info)

        return markets_out

    def find_market_by_et_end(
        self,
        target_end_hour: int,
        target_end_minute: int = 0,
        duration_minutes: int = 15,
        target_date: Optional[str] = None,
    ) -> Optional[Dict]:
        """Find a 15-minute market whose end time in ET (America/New_York) matches the target hour/minute.

        If `target_date` is provided (string `YYYY-MM-DD`), the market's end date in ET
        must also match that date. Returns the first matching market dict from Gamma
        results with tokens present, or None.
        """
        markets = self.get_15min_markets_gamma(sample_limit=300)
        try:
            tz_et = ZoneInfo("America/New_York")
        except Exception:
            # If tzdata not available (Windows without tzdata package), fallback to fixed -5h offset (EST).
            print(
                "Warning: ZoneInfo('America/New_York') not available — falling back to UTC-5 offset.\n"
                "Install the 'tzdata' package for accurate DST handling."
            )
            tz_et = timezone(timedelta(hours=-5))

        # parse target_date if provided
        target_date_obj = None
        if target_date:
            try:
                target_date_obj = datetime.fromisoformat(target_date).date()
            except Exception:
                # allow YYYY-MM-DD strings only
                try:
                    target_date_obj = datetime.strptime(target_date, "%Y-%m-%d").date()
                except Exception:
                    target_date_obj = None

        for m in markets:
            end_raw = m.get("endDate")
            if not end_raw:
                continue
            try:
                # parse ISO (assume UTC Z format)
                end_dt = datetime.fromisoformat(end_raw.replace("Z", "+00:00"))
            except Exception:
                continue

            # convert to ET
            end_et = end_dt.astimezone(tz_et)

            # match hour/minute
            if end_et.hour != target_end_hour or end_et.minute != target_end_minute:
                continue

            # if a target_date was provided, ensure dates match
            if target_date_obj and end_et.date() != target_date_obj:
                continue

            # confirm tokens exist
            if m.get("tokens") and ("yes" in m["tokens"] or "no" in m["tokens"]):
                return m

        return None

    # --- Order placement ---
    def place_limit_order(self, token_id: str, price: float, size: float, side: str = BUY) -> Optional[Dict]:
        try:
            if self.simulate or self.client is None:
                # Dry-run: return a mock response
                print(f"[SIM] Would place limit order: {side} {size}@{price:.4f} token={str(token_id)[:8]}...")
                return {'mock': True, 'side': side, 'size': size, 'price': price, 'token_id': token_id}

            order_args = OrderArgs(price=price, size=size, side=side, token_id=token_id)
            signed = self.client.create_order(order_args)
            resp = self.client.post_order(signed, OrderType.GTC)
            print(f"Placed limit order: {side} {size}@{price:.4f} token={token_id[:8]}...")
            return resp
        except Exception as e:
            print(f"Order failed: {e}")
            return None

    # --- Strategy orchestration ---
    def execute_sequential_strategy(self, market: Dict, binance_signal: str) -> Optional[bool]:
        yes_price = market.get("yes_price", 0.5)
        no_price = market.get("no_price", 0.5)

        # Basic strategy rules (same as the user's spec)
        if binance_signal == "BULLISH" and yes_price > 0.52:
            return self.place_no_first_strategy(market, no_price)
        if binance_signal == "BEARISH" and no_price > 0.52:
            return self.place_yes_first_strategy(market, yes_price)
        if yes_price + no_price < 1.02:
            return self.aggressive_hedge_strategy(market, yes_price, no_price)
        return None

    def place_no_first_strategy(self, market: Dict, current_no_price: float) -> bool:
        target_no_price = current_no_price * 0.98
        size = self.order_size
        r = self.place_limit_order(market["tokens"]["no"], target_no_price, size, side=BUY)
        if r:
            self.pending_orders[market["market_id"]] = {
                "market": market,
                "first_side": "NO",
                "first_price": target_no_price,
                "first_size": size,
                "placed_at": datetime.now(),
                "waiting_for": "YES_DROP",
                "target_yes_price": 0.48,
            }
            return True
        return False

    def place_yes_first_strategy(self, market: Dict, current_yes_price: float) -> bool:
        target_yes_price = current_yes_price * 0.98
        size = self.order_size
        r = self.place_limit_order(market["tokens"]["yes"], target_yes_price, size, side=BUY)
        if r:
            self.pending_orders[market["market_id"]] = {
                "market": market,
                "first_side": "YES",
                "first_price": target_yes_price,
                "first_size": size,
                "placed_at": datetime.now(),
                "waiting_for": "NO_DROP",
                "target_no_price": 0.48,
            }
            return True
        return False

    def aggressive_hedge_strategy(self, market: Dict, yes_price: float, no_price: float) -> bool:
        # Attempt small-size near equilibrium trades
        size = max(1.0, self.order_size / 5.0)
        # Place smaller YES and NO buys to capture tiny spreads
        rp = self.place_limit_order(market["tokens"]["yes"], yes_price * 0.995, size, side=BUY)
        rn = self.place_limit_order(market["tokens"]["no"], no_price * 0.995, size, side=BUY)
        return bool(rp or rn)

    # --- Monitoring and completing hedges ---
    def monitor_and_complete_hedges(self, current_markets: List[Dict]) -> int:
        completed = []
        for market_id, pending in list(self.pending_orders.items()):
            current_market = next((m for m in current_markets if m["market_id"] == market_id), None)
            if not current_market:
                continue

            current_yes = current_market.get("yes_price", 0.5)
            current_no = current_market.get("no_price", 0.5)
            elapsed = (datetime.now() - pending["placed_at"]).total_seconds()

            if elapsed > self.expiry_seconds:
                print(f"Order expired for {market_id}")
                completed.append(market_id)
                continue

            if pending["waiting_for"] == "YES_DROP" and current_yes <= pending.get("target_yes_price", 0.48):
                if self.complete_yes_side(pending, current_yes):
                    completed.append(market_id)

            if pending["waiting_for"] == "NO_DROP" and current_no <= pending.get("target_no_price", 0.48):
                if self.complete_no_side(pending, current_no):
                    completed.append(market_id)

        for mid in completed:
            self.pending_orders.pop(mid, None)

        return len(completed)

    def complete_yes_side(self, pending: Dict, current_yes_price: float) -> bool:
        total_cost = pending["first_price"] + current_yes_price
        if total_cost < 1.0 - self.min_profit_threshold:
            profit = 1.0 - total_cost
            r = self.place_limit_order(pending["market"]["tokens"]["yes"], current_yes_price, pending["first_size"], side=BUY)
            if r:
                print(f"HEDGE COMPLETED for {pending['market']['market_id']}: profit={profit:.4f}")
                self.completed_hedges.append({
                    "market": pending["market"]["question"],
                    "total_cost": total_cost,
                    "profit": profit,
                    "timestamp": datetime.now(),
                })
                return True
        return False

    def complete_no_side(self, pending: Dict, current_no_price: float) -> bool:
        total_cost = pending["first_price"] + current_no_price
        if total_cost < 1.0 - self.min_profit_threshold:
            profit = 1.0 - total_cost
            r = self.place_limit_order(pending["market"]["tokens"]["no"], current_no_price, pending["first_size"], side=BUY)
            if r:
                print(f"HEDGE COMPLETED for {pending['market']['market_id']}: profit={profit:.4f}")
                self.completed_hedges.append({
                    "market": pending["market"]["question"],
                    "total_cost": total_cost,
                    "profit": profit,
                    "timestamp": datetime.now(),
                })
                return True
        return False

    # --- Main loop ---
    def run_bot(self, poll_interval: int = 10):
        print("Starting Sequential Market Maker...")
        while True:
            try:
                sig, btc_price = self.get_binance_btc_signal()
                print(f"BTC: {btc_price:.2f} signal={sig}")

                # Use Gamma-backed 15m market fetch when available
                try:
                    markets = self.get_15min_markets_gamma()
                    if not markets:
                        markets = self.get_15min_markets()
                except Exception:
                    markets = self.get_15min_markets()
                print(f"Found {len(markets)} markets")

                for m in markets:
                    self.execute_sequential_strategy(m, sig)

                completed = self.monitor_and_complete_hedges(markets)
                if completed:
                    print(f"Completed {completed} hedges")

                print(f"Pending: {len(self.pending_orders)} | Completed hedges: {len(self.completed_hedges)}")
                time.sleep(poll_interval)

            except KeyboardInterrupt:
                print("KeyboardInterrupt received — stopping bot")
                break
            except Exception as e:
                print(f"Error in main loop: {e}")
                time.sleep(30)

    # --- Simulation runner ---
    def simulate_market_for_15min(self, market: Dict, step_seconds: int = 5, run_seconds: int = 60):
        """Simulate the sequential strategy on a single market for `run_seconds` seconds (default 60).

        This simulation uses live Binance BTC signal and simulated market price movement
        influenced by that signal. Orders are not actually posted when `self.simulate=True`.
        """
        print(f"Starting simulation for market {market.get('market_id')} ({market.get('question')})")
        yes = market.get('yes_price', 0.5)
        no = market.get('no_price', 0.5)

        start = datetime.now(timezone.utc)
        end = start + timedelta(seconds=run_seconds)

        while datetime.now(timezone.utc) < end:
            sig, btc_price = self.get_binance_btc_signal()
            print(f"[SIM] BTC {btc_price:.2f} signal={sig} | YES={yes:.3f} NO={no:.3f}")

            # Execute strategy decisions based on current simulated prices
            sim_market = {
                'market_id': market.get('market_id'),
                'question': market.get('question'),
                'tokens': market.get('tokens'),
                'yes_price': yes,
                'no_price': no,
            }
            self.execute_sequential_strategy(sim_market, sig)

            # Simulate small price movement: bullish -> YES up, BEARISH -> YES down
            move = 0.0
            if sig == 'BULLISH':
                move = 0.002  # +0.2%
            elif sig == 'BEARISH':
                move = -0.002

            # Apply move (yes increases/decreases, no is 1-yes)
            yes = max(0.01, min(0.99, yes * (1.0 + move)))
            no = max(0.01, 1.0 - yes)

            # Check if any pending hedges can be completed using these simulated prices
            current_market = {
                'market_id': market.get('market_id'),
                'tokens': market.get('tokens'),
                'yes_price': yes,
                'no_price': no,
            }
            completed = self.monitor_and_complete_hedges([current_market])
            if completed > 0:
                print(f"[SIM] Completed {completed} hedges")

            time.sleep(step_seconds)

        print("Simulation finished")


if __name__ == "__main__":
    # Basic config via environment variables
    HOST = os.getenv("CLOB_HOST", "https://clob.polymarket.com")
    KEY = os.getenv("POLY_PRIVATE_KEY", "")
    CHAIN_ID = int(os.getenv("POLY_CHAIN_ID", "137"))
    PROXY = os.getenv("POLY_PROXY_ADDR", "")
    SIGN_TYPE = int(os.getenv("POLY_SIGN_TYPE", "1"))

    if not KEY:
        print("ERROR: Set POLY_PRIVATE_KEY environment variable before running the bot.")
        print("Example in PowerShell: $env:POLY_PRIVATE_KEY='your_key_here'")
        raise SystemExit(1)

    client = ClobClient(HOST, key=KEY, chain_id=CHAIN_ID, signature_type=SIGN_TYPE, funder=PROXY if PROXY else None)

    # Some deployments do not support dynamic client/API credential registration.
    # Attempt dynamic registration, but fall back to environment-provided creds
    # or to simulate mode if not available.
    simulate_mode = False
    try:
        creds = client.create_or_derive_api_creds()
        if creds:
            client.set_api_creds(creds)
        else:
            raise RuntimeError("create_or_derive_api_creds returned no credentials")
    except Exception as e:
        print(f"Warning: dynamic client registration failed: {e}")
        # Try loading API creds from environment variable POLY_API_CREDS_JSON
        env_creds = os.getenv("POLY_API_CREDS_JSON")
        if env_creds:
            try:
                client.set_api_creds(json.loads(env_creds))
                print("Loaded API creds from POLY_API_CREDS_JSON")
            except Exception as ee:
                print(f"Failed to parse POLY_API_CREDS_JSON: {ee}")
                client = None
                simulate_mode = True
        else:
            # No env creds available — run in simulate mode to avoid accidental live orders
            print("No API creds available in environment. Running in simulate (dry-run) mode.")
            client = None
            simulate_mode = True

    bot = SequentialMarketMaker(client, simulate=simulate_mode)
    if simulate_mode:
        print("SequentialMarketMaker: running in simulate=True (dry-run). Set POLY_API_CREDS_JSON or enable dynamic registration to run live.")

    bot.run_bot()
