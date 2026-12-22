import requests
import json

GRAPH_URL = "https://api.thegraph.com/subgraphs/name/polymarket/matic-mainnet"


def fetch_active_markets(limit: int = 50):
    query = f"""
    {{
      markets(where: {{ status: "Active" }}, first: {limit}, orderBy: createdAt, orderDirection: desc) {{
        id
        question
        outcomes {{ id outcome price }}
      }}
    }}
    """

    try:
        r = requests.post(GRAPH_URL, json={"query": query}, timeout=10)
        r.raise_for_status()
        return r.json()
    except Exception as e:
        print(f"Error fetching markets: {e}")
        return None


def print_markets(raw_json):
    if not raw_json:
        print("No data returned")
        return

    markets = raw_json.get("data", {}).get("markets", [])
    if not markets:
        print("No active markets found")
        return

    for i, m in enumerate(markets, start=1):
        print(f"\n[{i}] Market ID: {m.get('id')}")
        print(f"Question: {m.get('question')}")
        for o in m.get('outcomes', []):
            print(f"  - Outcome: {o.get('outcome')} | Token ID: {o.get('id')} | Price: {o.get('price')}")


def main():
    print("Fetching latest active markets (up to 50)...")
    data = fetch_active_markets(50)
    print_markets(data)


if __name__ == '__main__':
    main()
