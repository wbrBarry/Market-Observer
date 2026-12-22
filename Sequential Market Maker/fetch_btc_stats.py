import requests
from datetime import datetime

BINANCE_PRICE_URL = "https://api.binance.com/api/v3/ticker/price?symbol=BTCUSDT"
BINANCE_24H_URL = "https://api.binance.com/api/v3/ticker/24hr?symbol=BTCUSDT"


def fetch_price():
    r = requests.get(BINANCE_PRICE_URL, timeout=5)
    r.raise_for_status()
    return float(r.json().get("price", 0.0))


def fetch_24h_stats():
    r = requests.get(BINANCE_24H_URL, timeout=5)
    r.raise_for_status()
    return r.json()


def pretty_print(stats: dict, price: float):
    now = datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S UTC")
    print(f"BTCUSDT — {now}")
    print("----------------------------------------")
    print(f"Latest price: {price:,.2f} USDT")
    print(f"24h change: {stats.get('priceChange', 'N/A')} ({stats.get('priceChangePercent', 'N/A')}%)")
    print(f"24h high: {stats.get('highPrice', 'N/A')} | 24h low: {stats.get('lowPrice', 'N/A')}")
    print(f"24h volume (BTC): {stats.get('volume', 'N/A')} | Quote volume (USDT): {stats.get('quoteVolume', 'N/A')}")
    print(f"Open time: {stats.get('openTime')} | Close time: {stats.get('closeTime')}")


def main():
    try:
        price = fetch_price()
        stats = fetch_24h_stats()
        pretty_print(stats, price)
    except Exception as e:
        print(f"Error fetching Binance data: {e}")


if __name__ == '__main__':
    main()
