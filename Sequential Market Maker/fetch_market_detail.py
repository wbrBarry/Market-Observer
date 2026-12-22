import requests
import json

def fetch_market(market_id):
    url = f"https://gamma-api.polymarket.com/markets/{market_id}"
    r = requests.get(url, timeout=10)
    r.raise_for_status()
    return r.json()

if __name__ == '__main__':
    mid = '688533'
    try:
        data = fetch_market(mid)
        print(json.dumps(data, indent=2)[:4000])
    except Exception as e:
        print('Error fetching market:', e)
