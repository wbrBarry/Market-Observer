import requests
import time
import traceback
import json
from datetime import datetime, timezone

# Gamma API base
GAMMA_BASE = "https://gamma-api.polymarket.com"


def fetch_events(limit=50, offset=0):
    url = f"{GAMMA_BASE}/events?order=id&ascending=false&closed=false&limit={limit}&offset={offset}"
    r = requests.get(url, timeout=10)
    r.raise_for_status()
    return r.json()


def fetch_markets_for_event(event_id):
    url = f"{GAMMA_BASE}/events/{event_id}/markets"
    r = requests.get(url, timeout=10)
    r.raise_for_status()
    return r.json()


def parse_iso(ts):
    try:
        return datetime.fromisoformat(ts.replace('Z', '+00:00'))
    except Exception:
        return None


def main(pages=2, per_page=50, sample_size=20):
    """Fetch recent events/markets (no time filtering) and print a sample of markets
    with their end/close times and outcome token IDs so we can inspect durations.
    """
    print(f"Fetching up to {pages*per_page} recent active events from Gamma API...")
    collected = []

    for page in range(pages):
        offset = page * per_page
        print(f"Requesting events offset={offset} limit={per_page}...")
        data = fetch_events(limit=per_page, offset=offset)
        events = data if isinstance(data, list) else data.get('events') or data.get('data') or []

        if not events:
            print("No events in this page, stopping.")
            break

        for ev in events:
            if not isinstance(ev, dict):
                # Unexpected event shape; skip
                continue
            markets = ev.get('markets')
            if markets is None:
                try:
                    markets = fetch_markets_for_event(ev.get('id'))
                except Exception:
                    markets = []

            # Normalize markets to a list if the API returned a dict wrapper
            if isinstance(markets, dict):
                markets = markets.get('markets') or markets.get('data') or []

            for m in markets or []:
                if not isinstance(m, dict):
                    # Unexpected market shape (string id etc.)
                    print(f"Skipping unexpected market entry: {repr(m)[:200]}")
                    continue
                # Try to get possible end/close/resolution fields
                end_ts = (
                    m.get('end_time')
                    or m.get('endDate')
                    or m.get('end_date')
                    or m.get('closes_at')
                    or m.get('resolution_time')
                    or m.get('endAt')
                    or m.get('close_time')
                    or ev.get('endDate')
                )
                end_dt = parse_iso(end_ts) if end_ts else None

                tokens = []
                outcomes_field = m.get('outcomes') or []
                # If the API returned outcomes as a JSON string, try to decode it
                if isinstance(outcomes_field, str):
                    try:
                        parsed_outcomes = json.loads(outcomes_field)
                        outcomes_field = parsed_outcomes
                    except Exception:
                        # leave as-is (will be iterated as characters below)
                        pass
                # Build outcome labels list (normalize dicts and strings)
                outcome_labels = []
                for o in outcomes_field or []:
                    if isinstance(o, dict):
                        outcome_label = (
                            o.get('tag')
                            or o.get('name')
                            or o.get('title')
                            or o.get('label')
                            or o.get('side')
                            or o.get('outcome')
                        )
                    else:
                        outcome_label = str(o)
                    outcome_labels.append(outcome_label)

                # Try to parse CLOB token ids if the field exists (JSON-encoded string)
                clob_token_ids = []
                raw_clob = m.get('clobTokenIds') or m.get('clob_token_ids') or m.get('clobIds')
                if isinstance(raw_clob, str):
                    try:
                        clob_token_ids = json.loads(raw_clob)
                    except Exception:
                        clob_token_ids = []
                elif isinstance(raw_clob, list):
                    clob_token_ids = raw_clob

                # Zip labels with token ids (if available)
                for idx, label in enumerate(outcome_labels):
                    token_id = clob_token_ids[idx] if idx < len(clob_token_ids) else None
                    tokens.append({'outcome': label, 'token_id': token_id})

                collected.append({
                    'event_id': ev.get('id'),
                    'event_slug': ev.get('slug') or ev.get('name'),
                    'market_id': m.get('id'),
                    'market_slug': m.get('slug') or m.get('name'),
                    'end_time_raw': end_ts,
                    'end_time_parsed': end_dt.isoformat() if end_dt else None,
                    'tokens': tokens,
                })

                if len(collected) >= sample_size:
                    break

        if len(collected) >= sample_size:
            break

    if not collected:
        print("No markets collected from Gamma API pages.")
        return

    print(f"Printing sample of {len(collected)} recent markets (end times + token ids):\n")
    for i, mm in enumerate(collected, start=1):
        print(f"[{i}] Market ID: {mm['market_id']} (event {mm['event_id']})")
        print(f"    slug: {mm.get('market_slug')} | end_time_raw: {mm.get('end_time_raw')} | parsed: {mm.get('end_time_parsed')}")
        for t in mm['tokens']:
            print(f"      - {t.get('outcome')} -> token_id: {t.get('token_id')}")


if __name__ == '__main__':
    # Default: fetch 2 pages of 50 events and print a sample of recent markets
    try:
        main(pages=2, per_page=50, sample_size=20)
    except Exception as e:
        print("Unhandled exception in main:\n")
        print(traceback.format_exc())
