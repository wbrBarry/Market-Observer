# Polymarket 15-Minute Up/Down Bots

Experimental Python bots and tools for Polymarket's 15-minute crypto **Up/Down** markets (BTC, ETH, SOL, XRP).

The core idea in most of them is **complete-set arbitrage**: each market resolves to exactly one of `Up` or `Down`, so one Up share plus one Down share always pays out $1.00. If you can buy both for less than $1.00 combined, the difference is profit at resolution. Later versions add maker-side quoting, a rough Binance-price probability model, one-sided entries, stop-loss logic, and on-chain auto-redeem.

> ⚠️ **Research code. Use at your own risk.** These scripts can place real orders with real money. They are not audited and carry no guarantee of profit. Read the code and run in dry-run mode first.

---

## Repository layout

The scripts are the development history of the project, from simplest to most advanced. Most code comments and log messages are in Chinese.

### Market observers (read-only, no keys needed)
| File | What it does |
|---|---|
| `polymarket_observer_v1.py` | Polls the order books of a hardcoded list of 15m market slugs and highlights moments when `up_ask + down_ask < 0.99`. |
| `polymarket_observer_v2.py` / `_v3.py` | Find the current 15m markets for BTC/ETH/SOL/XRP automatically and poll them every 0.5s. |

### Trading bots
| File | Approach | Default mode |
|---|---|---|
| `15minbot-v1.py`, `-v2.py` | Phase-aware (open / middle / gamma / final) complete-set arbitrage. Simulated orders only. Writes `positions_YYYYMMDD.json`. | Dry run |
| `15minbot-v3.py` | Same as v2, plus live order placement through `py-clob-client`. | Dry run (`PolymarketTrader(dry_run=True)`) |
| `15min-arb-longonly-v10.py` | Long-only hybrid: maker bids to build complete sets below $1, plus small single-leg probes driven by a Binance-based probability model. | `DRY_RUN = True` |
| `15min-v11.py` | v10 with live trading. Credentials are set **in the file** (`POLY_PRIVATE_KEY`, `POLY_FUNDER`). Leave them empty in commits. | ⚠️ `DRY_RUN = False`, `LIVE_CONFIRM = True` |
| `pm15m.py` | WebSocket rewrite (market + user channels): asynchronous one-leg-at-a-time entries, a probability-based directional stop-loss, and fill reconciliation over REST. | ⚠️ `DRY_RUN = False`, `LIVE_CONFIRM = True` |
| `pm15m2.py` | `pm15m.py` plus position monitoring against the Polymarket data API and on-chain auto-redeem of resolved positions through `web3`. | ⚠️ `DRY_RUN = False`, `LIVE_CONFIRM = True` |

### Other
| File | What it does |
|---|---|
| `polymarket_hedger.py` | Reads a trader-activity JSONL file, detects accumulation on one side of a 15m market, and hedges by buying the opposite side. Dry run by default. `--live` also requires `LIVE_CONFIRM=YES_I_CONFIRM`. |
| `test_API.py` | Minimal `py-clob-client` smoke test. **Places a real GTC order** (5 shares at $0.01). |
| `Sequential Market Maker/` | Separate prototype: places one side first, then completes the hedge once the other side becomes cheap enough. Includes small Gamma/Binance fetch helpers. See its own [README](Sequential%20Market%20Maker/README.md). |

---

## Setup

Requires Python 3.10+.

```bash
python -m venv venv
# Windows
venv\Scripts\activate
# macOS / Linux
source venv/bin/activate

pip install -r requirements.txt
```

### Credentials

The scripts read credentials from **environment variables**. They do not load a `.env` file automatically. `.env.example` lists every variable that any script uses.

PowerShell:
```powershell
$env:POLY_PRIVATE_KEY = "0x..."
$env:POLY_FUNDER      = "0x..."   # your Polymarket proxy address
$env:POLY_SIGNATURE_TYPE = "1"    # 0 = EOA, 1 = Email/Magic, 2 = browser-wallet proxy
```

bash:
```bash
export POLY_PRIVATE_KEY=0x...
export POLY_FUNDER=0x...
export POLY_SIGNATURE_TYPE=1
```

**Never hardcode a private key in a script, and never commit one.** `.gitignore` already excludes `.env`, `Key.txt`, and runtime output files.

---

## Running

Start with a read-only observer:
```bash
python polymarket_observer_v3.py
```

Run a bot in simulation:
```bash
python 15min-arb-longonly-v10.py   # DRY_RUN = True by default
python 15minbot-v2.py              # simulated orders only
```

Before running `15min-v11.py`, `pm15m.py`, or `pm15m2.py`, open the file and check the `CONFIG` block at the top. These three **trade live by default**. Set `DRY_RUN = True` or `LIVE_CONFIRM = False` until you are ready. Sizing limits (`START_CASH`, `MAX_TOTAL_USD`, and so on) can be overridden through environment variables.

---

## Data sources

- **Gamma API** (`gamma-api.polymarket.com`): market discovery and metadata
- **CLOB API / WebSocket** (`clob.polymarket.com`): order books, order placement, and fills
- **Data API** (`data-api.polymarket.com`): positions and trader activity (`pm15m2.py`, `polymarket_hedger.py`)
- **Binance** (`api.binance.com`): spot prices for the probability model

## Acknowledgements

- [`py-clob-client`](https://github.com/Polymarket/py-clob-client): Polymarket's official CLOB client
- [`Polymarket/agents`](https://github.com/Polymarket/agents): used as a reference (MIT license; not included in this repo)

## Disclaimer

This project is for educational and research purposes only. It is not financial advice. Prediction-market trading may be restricted where you live, so check Polymarket's terms and your local laws before trading.
