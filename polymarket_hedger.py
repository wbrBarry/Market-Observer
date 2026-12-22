#!/usr/bin/env python3
"""
Polymarket-native hedger: detects accumulation on 15m Up/Down markets and hedges by buying opposite side.

Instead of hedging with Binance BTC futures, we place counter-orders directly on Polymarket.

Strategy:
 - Trader accumulates "Buy Up" at price P_up → We buy "Down" at price P_down
 - Hedge sizing: if trader accumulated $1000 Up at 0.50, we buy $900 Down at 0.45
 - This creates a delta-neutral book: small price moves don't hurt us, only big moves do
 - Goal: capture the spread (P_up + P_down should sum to ~1.00; exploit any imbalance)

Usage:
  python /workspace/polymarket_hedger.py --activity activity.jsonl --market-slug btc-updown-15m-1763367300 --dry-run

Configuration via environment:
  POLY_KEY: Private key (from reveal.magic.link)
  POLY_PROXY: Proxy address (from profile)
  POLY_CHAIN_ID: 137 for Polygon (default)
"""
import argparse
import json
import os
import sys
from datetime import datetime, timezone
from collections import defaultdict

try:
    import requests
except ImportError:
    requests = None

try:
    from py_clob_client.client import ClobClient
    from py_clob_client.clob_types import OrderArgs, OrderType
    from py_clob_client.order_builder.constants import BUY, SELL
except (ImportError, ModuleNotFoundError):
    ClobClient = None
    OrderArgs = None
    OrderType = None
    BUY = 'BUY'
    SELL = 'SELL'


GAMMA_API = 'https://gamma-api.polymarket.com'
CLOB_HOST = 'https://clob.polymarket.com'
CLOB_API = 'https://clob.polymarket.com'
DATA_API = 'https://data-api.polymarket.com'


def fetch_market(slug):
    """Fetch market JSON from Gamma API."""
    if not requests:
        print("requests library required", file=sys.stderr)
        return None
    try:
        r = requests.get(f"{GAMMA_API}/markets/slug/{slug}", timeout=15)
        r.raise_for_status()
        return r.json()
    except Exception as e:
        print(f"Error fetching market: {e}", file=sys.stderr)
        return None


def fetch_live_prices_from_clob(token_ids, market_slug=None):
    """
    Fetch live prices from CLOB /markets endpoint.
    Searches all active markets for matching token IDs and returns their live prices.
    
    Args:
        token_ids: list of token IDs to find prices for
        market_slug: optional market slug to narrow search (not used for filtering, just info)
    
    Returns:
        dict with token_id -> mid_price mapping
    """
    if not requests:
        return {}
    
    prices = {}
    token_set = set(token_ids)
    
    try:
        # Fetch all active markets from CLOB
        r = requests.get(f"{CLOB_API}/markets", timeout=10)
        r.raise_for_status()
        markets_data = r.json()
        
        # Search through markets for our token IDs
        for market in markets_data.get('data', []):
            for token in market.get('tokens', []):
                token_id = token.get('token_id', '')
                if token_id in token_set and token_id not in prices:
                    # Found live price for this token
                    price = token.get('price')
                    if price is not None:
                        prices[token_id] = float(price)
            
            # Early exit if we found all tokens
            if len(prices) == len(token_set):
                break
    
    except Exception as e:
        # Silently fail - will use Gamma prices as fallback
        pass
    
    return prices


def get_token_info(market):
    """Extract token IDs and current prices from market JSON."""
    try:
        outcomes = market.get('outcomes', [])
        prices_raw = market.get('outcomePrices', [])
        token_ids_raw = market.get('clobTokenIds', [])
        
        # Parse prices (may be JSON string or list)
        if isinstance(prices_raw, str):
            prices = json.loads(prices_raw)
        else:
            prices = prices_raw
        prices = [float(p) for p in prices]
        
        # Parse token IDs (may be JSON string or list)
        if isinstance(token_ids_raw, str):
            token_ids = json.loads(token_ids_raw)
        else:
            token_ids = token_ids_raw
        token_ids = [str(t) for t in token_ids]
        
        # Extract prices
        up_price = prices[0] if len(prices) > 0 else None
        down_price = prices[1] if len(prices) > 1 else None
        
        # If down_price is 0 or None, derive it from up_price (should sum to ~1.0)
        if (not down_price or down_price == 0) and up_price:
            down_price = 1.0 - float(up_price)
        
        return {
            'outcomes': outcomes,
            'prices': [up_price, down_price],
            'token_ids': token_ids,
            'up_price': up_price,
            'down_price': down_price,
            'up_token_id': token_ids[0] if len(token_ids) > 0 else None,
            'down_token_id': token_ids[1] if len(token_ids) > 1 else None,
        }
    except Exception as e:
        print(f"Error parsing market: {e}", file=sys.stderr)
        return None


def load_activity(filepath):
    """Load parsed JSONL activity."""
    records = []
    try:
        with open(filepath, 'r') as f:
            for line in f:
                if line.strip():
                    records.append(json.loads(line))
    except Exception as e:
        print(f"Error loading activity: {e}", file=sys.stderr)
    return records


def detect_accumulations(records, threshold=200, min_buys=3):
    """Detect rapid accumulation patterns."""
    state = defaultdict(list)
    accumulations = []
    
    for rec in records:
        market = rec.get('market', 'unknown')
        side = rec.get('side', '?')
        usd = float(rec.get('usd') or 0)
        
        key = (market, side)
        state[key].append(usd)
        
        total_usd = sum(state[key])
        num_buys = len(state[key])
        
        if total_usd >= threshold and num_buys >= min_buys and num_buys <= 15:
            accumulations.append({
                'market': market,
                'side': side,
                'notional_usd': total_usd,
                'num_buys': num_buys
            })
            state[key] = []  # Reset to avoid duplicates
    
    return accumulations


def create_hedge_orders(accumulations, token_info, hedge_ratio=0.9):
    """
    Create hedge orders for each accumulation.
    
    If trader accumulated Up at P_up, we buy Down at P_down.
    Hedge size = notional_usd * hedge_ratio.
    """
    orders = []
    
    up_price = token_info.get('up_price')
    down_price = token_info.get('down_price')
    up_token_id = token_info.get('up_token_id')
    down_token_id = token_info.get('down_token_id')
    
    # Check we have required data (prices can be 0 for binary markets, so don't check truthiness)
    if up_price is None or down_price is None or not up_token_id or not down_token_id:
        print("Missing price or token data", file=sys.stderr)
        return []
    
    for acc in accumulations:
        side = acc['side']
        notional = acc['notional_usd']
        
        hedge_notional = notional * hedge_ratio
        
        # If trader accumulated Up, we hedge by buying Down (and vice versa)
        if side.upper() == 'UP':
            # Buy Down tokens
            token_id = down_token_id
            price = down_price
            hedge_side = 'DOWN'
        else:
            # Buy Up tokens
            token_id = up_token_id
            price = up_price
            hedge_side = 'UP'
        
        # Calculate number of shares
        # If price is 0, we can't buy (skip this order)
        if price <= 0:
            print(f"Warning: {hedge_side} price is {price}, skipping hedge", file=sys.stderr)
            continue
        
        shares = hedge_notional / price
        
        orders.append({
            'action': 'hedge_order',
            'trader_side': side,
            'hedge_side': hedge_side,
            'token_id': token_id,
            'price': price,
            'notional': hedge_notional,
            'shares': shares,
            'clob_side': 'BUY'
        })
    
    return orders


def place_order_dry_run(order, index):
    """Simulate order placement."""
    print(f"DRY-RUN ORDER {index + 1}:", file=sys.stderr, flush=True)
    print(f"  Hedge {order['trader_side']:4} by buying {order['hedge_side']:4}", file=sys.stderr, flush=True)
    print(f"  Token ID: {order['token_id'][:20]}...", file=sys.stderr, flush=True)
    print(f"  Price: ${order['price']:.2f}, Shares: {order['shares']:.2f}, Notional: ${order['notional']:.2f}", file=sys.stderr, flush=True)
    
    return {
        'action': 'order_placed_dry_run',
        'index': index,
        'order': order
    }


def place_order_live(order, client, index):
    """Place actual order via py-clob-client."""
    if not client:
        print(f"ERROR: py-clob-client not initialized", file=sys.stderr)
        return None
    
    try:
        order_args = OrderArgs(
            price=order['price'],
            size=order['shares'],
            side=order['clob_side'],
            token_id=order['token_id']
        )
        signed_order = client.create_order(order_args)
        resp = client.post_order(signed_order, OrderType.GTC)
        
        print(f"LIVE ORDER {index + 1} PLACED:", file=sys.stderr, flush=True)
        print(f"  Response: {resp}", file=sys.stderr, flush=True)
        
        return {
            'action': 'order_placed_live',
            'index': index,
            'order': order,
            'response': resp
        }
    except Exception as e:
        print(f"ERROR placing order {index + 1}: {e}", file=sys.stderr, flush=True)
        return {
            'action': 'order_failed',
            'index': index,
            'error': str(e)
        }


def run_hedger(activity_file, market_slug, threshold=200, min_buys=3, hedge_ratio=0.9, dry_run=True):
    """Main hedger loop."""
    print(f"Polymarket Hedger | Market: {market_slug}", file=sys.stderr, flush=True)
    print(f"Dry-run: {dry_run} | Threshold: ${threshold} | Hedge ratio: {hedge_ratio}\n", file=sys.stderr, flush=True)
    
    # Load activity
    records = load_activity(activity_file)
    print(f"Loaded {len(records)} activity records\n", file=sys.stderr, flush=True)
    
    # Detect accumulations
    accumulations = detect_accumulations(records, threshold, min_buys)
    print(f"Detected {len(accumulations)} accumulations\n", file=sys.stderr, flush=True)
    
    for i, acc in enumerate(accumulations):
        print(f"  [{i+1}] {acc['side']:4} {acc['num_buys']:2} buys | ${acc['notional_usd']:.2f}", file=sys.stderr, flush=True)
    print("", file=sys.stderr, flush=True)
    
    # Fetch market data
    market = fetch_market(market_slug)
    if not market:
        print("Failed to fetch market", file=sys.stderr)
        return
    
    token_info = get_token_info(market)
    print(f"Market prices (from Gamma API): Up ${token_info['up_price']:.2f}, Down ${token_info['down_price']:.2f}\n", file=sys.stderr, flush=True)
    
    # Try to fetch live prices from CLOB order book
    token_ids = [token_info['up_token_id'], token_info['down_token_id']]
    live_prices = fetch_live_prices_from_clob(token_ids)
    
    if live_prices:
        print(f"Live prices (from CLOB): ", file=sys.stderr, flush=True, end='')
        for tid, price in live_prices.items():
            side = 'Up' if tid == token_ids[0] else 'Down'
            print(f"{side} ${price:.4f}, ", file=sys.stderr, flush=True, end='')
            if tid == token_ids[0]:
                token_info['up_price'] = price
            else:
                token_info['down_price'] = price
        print("\n", file=sys.stderr, flush=True)
    else:
        print("Using Gamma API prices (CLOB prices unavailable)\n", file=sys.stderr, flush=True)
    
    # Create hedge orders
    orders = create_hedge_orders(accumulations, token_info, hedge_ratio)
    print(f"Created {len(orders)} hedge orders\n", file=sys.stderr, flush=True)
    
    # Place orders
    if dry_run:
        print("="*80, file=sys.stderr, flush=True)
        print("DRY-RUN: Simulating order placement", file=sys.stderr, flush=True)
        print("="*80 + "\n", file=sys.stderr, flush=True)
        
        for i, order in enumerate(orders):
            result = place_order_dry_run(order, i)
            print(json.dumps(result, ensure_ascii=False), flush=True)
    
    else:
        # Live mode: initialize client
        if not ClobClient:
            print("py-clob-client not installed", file=sys.stderr)
            return
        
        poly_key = os.environ.get('POLY_KEY')
        poly_proxy = os.environ.get('POLY_PROXY')
        poly_chain_id = int(os.environ.get('POLY_CHAIN_ID', 137))
        live_confirm = os.environ.get('LIVE_CONFIRM')
        
        if not live_confirm == 'YES_I_CONFIRM':
            print("Live mode requires LIVE_CONFIRM=YES_I_CONFIRM", file=sys.stderr)
            return
        
        if not poly_key or not poly_proxy:
            print("Live mode requires POLY_KEY and POLY_PROXY environment variables", file=sys.stderr)
            return
        
        try:
            client = ClobClient(CLOB_HOST, key=poly_key, chain_id=poly_chain_id, 
                              signature_type=1, funder=poly_proxy)
            client.set_api_creds(client.create_or_derive_api_creds())
        except Exception as e:
            print(f"Failed to initialize client: {e}", file=sys.stderr)
            return
        
        print("="*80, file=sys.stderr, flush=True)
        print("LIVE MODE: Placing actual orders on Polymarket", file=sys.stderr, flush=True)
        print("="*80 + "\n", file=sys.stderr, flush=True)
        
        for i, order in enumerate(orders):
            result = place_order_live(order, client, i)
            if result:
                print(json.dumps(result, ensure_ascii=False, default=str), flush=True)


def main():
    parser = argparse.ArgumentParser(description="Polymarket-native hedger")
    parser.add_argument('--activity', '-a', required=True, help='Activity JSONL file')
    parser.add_argument('--market-slug', '-m', required=True, help='Market slug (e.g. btc-updown-15m-...)')
    parser.add_argument('--threshold', type=float, default=200, help='Accumulation threshold USD')
    parser.add_argument('--min-buys', type=int, default=3, help='Min buys to trigger')
    parser.add_argument('--hedge-ratio', type=float, default=0.9, help='Hedge ratio (0-1)')
    parser.add_argument('--dry-run', action='store_true', default=True, help='Simulate (default)')
    parser.add_argument('--live', action='store_true', help='Place real orders')
    args = parser.parse_args()
    
    run_hedger(args.activity, args.market_slug, args.threshold, args.min_buys, args.hedge_ratio, 
               dry_run=not args.live)


if __name__ == '__main__':
    main()
