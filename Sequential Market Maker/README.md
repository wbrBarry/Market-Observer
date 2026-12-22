# Sequential Market Maker (Polymarket CLOB)

This repository contains a simple sequential market making bot that:

- Uses Binance BTC price (very simple momentum proxy) to determine market sentiment
- Fetches 15-minute Polymarket markets from The Graph
- Places one-side-first limit orders on Polymarket CLOB, then waits to complete hedges
- Uses `py_clob_client` for CLOB REST order submission

Files:
- `sequential_market_maker.py` — main bot implementation
- `requirements.txt` — dependencies

Quick start (PowerShell):

1. Install dependencies (prefer a virtualenv):

```powershell
python -m venv .venv; .\.venv\Scripts\Activate; pip install -r requirements.txt
```

2. Export your Polymarket private key and optional proxy address:

```powershell
$env:POLY_PRIVATE_KEY='your_private_key_here'
$env:POLY_PROXY_ADDR='your_polymarket_proxy_address' # optional
$env:POLY_CHAIN_ID='137'
$env:POLY_SIGN_TYPE='1'
```

3. Run the bot:

```powershell
python .\sequential_market_maker.py
```

Notes & safety:
- This is a demonstration: the Binance signal is intentionally simple. Replace with a production-grade signal before using real funds.
- Always test in a simulated or low-value environment first. Understand on-chain costs and slippage.
- The bot requires a working `py_clob_client` implementation and valid Polymarket API keys.
