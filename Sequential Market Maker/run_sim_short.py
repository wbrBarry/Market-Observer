import json, requests, traceback
from sequential_market_maker import SequentialMarketMaker

market_id = '688541'
try:
    print('Fetching market detail for', market_id)
    resp = requests.get(f'https://gamma-api.polymarket.com/markets/{market_id}', timeout=10)
    resp.raise_for_status()
    data = resp.json()

    raw_clob = data.get('clobTokenIds') or data.get('clob_token_ids') or data.get('clobIds')
    clob_ids = []
    if isinstance(raw_clob, list):
        clob_ids = raw_clob
    elif isinstance(raw_clob, str):
        try:
            clob_ids = json.loads(raw_clob)
        except Exception:
            clob_ids = [raw_clob]

    yes_price = 0.5
    no_price = 0.5
    op = data.get('outcomePrices') or data.get('outcome_prices')
    if isinstance(op, list) and len(op) >= 2:
        try:
            yes_price = float(op[0])
            no_price = float(op[1])
        except Exception:
            pass

    print('Question:', data.get('question'))
    print('endDate:', data.get('endDate') or data.get('end_date'))
    print('clobTokenIds (first 2):', clob_ids[:2])
    print('outcomePrices:', yes_price, no_price)

    if len(clob_ids) < 2:
        raise SystemExit('No clob token ids available, aborting')

    market = {
        'market_id': market_id,
        'question': data.get('question'),
        'endDate': data.get('endDate') or data.get('end_date'),
        'tokens': {'yes': clob_ids[0], 'no': clob_ids[1]},
        'yes_price': yes_price,
        'no_price': no_price,
    }

    bot = SequentialMarketMaker(clob_client=None, simulate=True)
    print('Starting short dry-run simulation (15s) for market', market_id)
    bot.simulate_market_for_15min(market, step_seconds=3, run_seconds=15)
    print('Short simulation finished')

except Exception as e:
    print('Error during run:')
    traceback.print_exc()
