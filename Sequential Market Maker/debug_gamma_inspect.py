import requests
import json

URL = 'https://gamma-api.polymarket.com/events?order=id&ascending=false&closed=false&limit=10'

def main():
    r = requests.get(URL, timeout=10)
    r.raise_for_status()
    data = r.json()
    print('Top-level type:', type(data))
    print('Length:', len(data) if hasattr(data, '__len__') else 'n/a')

    for i, ev in enumerate(data[:5]):
        print('\n--- Event', i, 'type:', type(ev))
        if not isinstance(ev, dict):
            print('Event is not dict:', repr(ev)[:200])
            continue
        keys = list(ev.keys())
        print('Event keys sample:', keys[:20])
        markets = ev.get('markets')
        print(' Markets type:', type(markets))
        if isinstance(markets, list):
            for j, m in enumerate(markets[:5]):
                print('  market', j, 'type', type(m))
                if not isinstance(m, dict):
                    print('   market repr:', repr(m)[:200])
                else:
                    mkeys = list(m.keys())
                    print('   market keys sample:', mkeys[:20])

if __name__ == '__main__':
    main()
