import time
import json
import requests
from dataclasses import dataclass
from typing import List, Dict, Optional, Iterable
from datetime import datetime, timezone

# ------------------------
#  配置区
# ------------------------

GAMMA_BASE_URL = "https://gamma-api.polymarket.com"
CLOB_BASE_URL = "https://clob.polymarket.com"

POLL_INTERVAL_SECONDS = 0.5
SUM_PRICE_THRESHOLD = 0.99

SYMBOLS = ("btc", "eth", "sol", "xrp")  # 关注哪些币种


# ------------------------
#  数据结构
# ------------------------

@dataclass
class MarketInfo:
    id: str
    question: str
    outcomes: List[str]
    clob_token_ids: List[str]


@dataclass
class OrderBookSide:
    price: float
    size: float


@dataclass
class OrderBookSnapshot:
    token_id: str
    best_bid: Optional[OrderBookSide]
    best_ask: Optional[OrderBookSide]
    timestamp: str


# ------------------------
#  Gamma API 客户端（只用 /markets/slug）
# ------------------------

class GammaClient:
    def __init__(self, base_url: str = GAMMA_BASE_URL):
        self.base_url = base_url
        self.session = requests.Session()

    def get_market_by_slug(self, slug: str) -> MarketInfo:
        """
        GET /markets/slug/{slug}
        用 slug 精确拉一个市场，拿到 clobTokenIds 等信息。
        """
        url = f"{self.base_url}/markets/slug/{slug}"
        resp = self.session.get(url, timeout=10)
        resp.raise_for_status()
        data = resp.json()

        question = data.get("question") or data.get("title") or "N/A"
        raw_outcomes = data.get("shortOutcomes") or data.get("outcomes")
        raw_token_ids = data.get("clobTokenIds") or ""

        outcomes = self._parse_outcomes(raw_outcomes)
        clob_token_ids = self._parse_clob_token_ids(raw_token_ids)

        return MarketInfo(
            id=data["id"],
            question=question,
            outcomes=outcomes,
            clob_token_ids=clob_token_ids,
        )

    # -------- 解析辅助 --------
    def _parse_outcomes(self, raw_outcomes) -> List[str]:
        outcomes: List[str] = []
        if isinstance(raw_outcomes, list):
            outcomes = [str(x) for x in raw_outcomes]
        elif isinstance(raw_outcomes, str):
            try:
                parsed = json.loads(raw_outcomes)
                if isinstance(parsed, list):
                    outcomes = [str(x) for x in parsed]
                else:
                    outcomes = [s.strip().strip('"') for s in raw_outcomes.split(",")]
            except json.JSONDecodeError:
                outcomes = [s.strip().strip('"') for s in raw_outcomes.split(",")]
        return outcomes

    def _parse_clob_token_ids(self, raw_token_ids) -> List[str]:
        clob_token_ids: List[str] = []
        if isinstance(raw_token_ids, list):
            clob_token_ids = [str(x) for x in raw_token_ids]
        elif isinstance(raw_token_ids, str):
            try:
                parsed = json.loads(raw_token_ids)
                if isinstance(parsed, list):
                    clob_token_ids = [str(x) for x in parsed]
                else:
                    clob_token_ids = [
                        s.strip().strip('"')
                        for s in raw_token_ids.split(",")
                        if s.strip()
                    ]
            except json.JSONDecodeError:
                clob_token_ids = [
                    s.strip().strip('"')
                    for s in raw_token_ids.split(",")
                    if s.strip()
                ]
        return clob_token_ids


# ------------------------
#  CLOB API 客户端
# ------------------------

class ClobClient:
    def __init__(self, base_url: str = CLOB_BASE_URL):
        self.base_url = base_url
        self.session = requests.Session()

    def get_order_book(self, token_id: str) -> OrderBookSnapshot:
        url = f"{self.base_url}/book"
        params = {"token_id": token_id}
        resp = self.session.get(url, params=params, timeout=10)
        resp.raise_for_status()
        data = resp.json()

        bids = data.get("bids", [])
        asks = data.get("asks", [])

        best_bid = None
        best_ask = None

        if bids:
            best_bid = OrderBookSide(
                price=float(bids[0]["price"]),
                size=float(bids[0]["size"])
            )
        if asks:
            best_ask = OrderBookSide(
                price=float(asks[0]["price"]),
                size=float(asks[0]["size"])
            )

        timestamp = data.get("timestamp", "")

        return OrderBookSnapshot(
            token_id=token_id,
            best_bid=best_bid,
            best_ask=best_ask,
            timestamp=timestamp,
        )

    def get_price(self, token_id: str, side: str = "BUY") -> Optional[float]:
        url = f"{self.base_url}/price"
        params = {"token_id": token_id, "side": side}
        resp = self.session.get(url, params=params, timeout=10)
        if resp.status_code == 404:
            return None
        resp.raise_for_status()
        data = resp.json()
        price_str = data.get("price")
        if price_str is None:
            return None
        try:
            return float(price_str)
        except ValueError:
            return None


# ------------------------
#  观察者
# ------------------------

class MarketWatcher:
    def __init__(
        self,
        gamma_client: GammaClient,
        clob_client: ClobClient,
        poll_interval: int = POLL_INTERVAL_SECONDS,
        sum_threshold: float = SUM_PRICE_THRESHOLD,
        symbols: Iterable[str] = SYMBOLS,
    ):
        self.gamma_client = gamma_client
        self.clob_client = clob_client
        self.poll_interval = poll_interval
        self.sum_threshold = sum_threshold
        self.symbols = list(symbols)
        self.markets: Dict[str, MarketInfo] = {}  # slug -> MarketInfo

    def _current_15m_slot_ts(self) -> int:
        """
        当前 UTC 时间向下取整到 15 分钟档位，返回该档位的 Unix 时间戳（秒）。
        15 分钟 = 900 秒。
        """
        now_utc = datetime.now(timezone.utc)
        return int(now_utc.timestamp() // 900) * 900

    def load_markets(self):
        print("=== 初始化市场信息（按当前时间推 slug，然后用 /markets/slug 拉市场）===")
        self.markets.clear()

        base_slot = self._current_15m_slot_ts()
        # 优先尝试 当前档，其次上一档（有时候你在两档交界时刻启动）
        slot_offsets = [0, -1]

        for sym in self.symbols:
            loaded = False
            for offset in slot_offsets:
                ts = base_slot + offset * 900
                slug = f"{sym}-updown-15m-{ts}"
                try:
                    m = self.gamma_client.get_market_by_slug(slug)
                    self.markets[slug] = m
                    print(f"[OK] symbol={sym} 使用 slug={slug}")
                    print(f"     question = {m.question}")
                    print(f"     outcomes = {m.outcomes}")
                    print(f"     clob_token_ids = {m.clob_token_ids}")
                    loaded = True
                    break
                except requests.HTTPError as e:
                    if e.response is not None and e.response.status_code == 404:
                        # 这一档不存在，试试下一档
                        continue
                    else:
                        print(f"[ERROR] 拉市场失败 symbol={sym}, slug={slug}, err={e}")
                        break
                except Exception as e:
                    print(f"[ERROR] 拉市场失败 symbol={sym}, slug={slug}, err={e}")
                    break

            if not loaded:
                print(f"[WARN] symbol={sym} 当前/上一档都没找到 15min 市场，先跳过。")

        if not self.markets:
            print("[WARN] 最终没有任何市场被加载，后面轮询时不会有输出。")

        print("=== 初始化完成 ===\n")

    def poll_once(self):
        for slug, market in self.markets.items():
            if len(market.clob_token_ids) < 2:
                print(f"[WARN] 市场 outcomes < 2，跳过 slug={slug}")
                continue

            token_up = market.clob_token_ids[0]
            token_down = market.clob_token_ids[1]
            outcome_up = market.outcomes[0] if len(market.outcomes) > 0 else "Outcome0"
            outcome_down = market.outcomes[1] if len(market.outcomes) > 1 else "Outcome1"

            '''
            # 1) 盘口（book）更接近前端看到的深度
            try:
                book_up = self.clob_client.get_order_book(token_up)
                book_down = self.clob_client.get_order_book(token_down)
            except Exception as e:
                print(f"[ERROR] 拉订单簿失败 slug={slug}, err={e}")
                continue

            ask_up = book_up.best_ask.price if book_up.best_ask is not None else None
            ask_down = book_down.best_ask.price if book_down.best_ask is not None else None

            if ask_up is None or ask_down is None:
                print(f"[INFO] 有一边没有 ask，slug={slug}, up_ask={ask_up}, down_ask={ask_down}")
            else:
                sum_asks = ask_up + ask_down
                flag = "  "
                if sum_asks < self.sum_threshold:
                    flag = "!!"
                print(
                    f"{flag} [BOOK] slug={slug} | "
                    f"{outcome_up}_ask={ask_up:.4f}, {outcome_down}_ask={ask_down:.4f}, "
                    f"sum={sum_asks:.4f}"
                )
            '''
            # 2) /price 给出的“市场价”（撮合价格），作为参考
            try:
                price_up = self.clob_client.get_price(token_up, side="BUY")
                price_down = self.clob_client.get_price(token_down, side="BUY")
            except Exception as e:
                print(f"[ERROR] 拉价格失败 slug={slug}, err={e}")
                continue

            if price_up is None or price_down is None:
                print(f"[INFO] 有一边没有有效价格 slug={slug}, up={price_up}, down={price_down}")
                continue

            sum_prices = price_up + price_down
            flag = "  "
            if sum_prices < self.sum_threshold:
                flag = "!!"

            print(
                f"{flag} [PRICE] slug={slug} | "
                f"{outcome_up}_BUY={price_up:.4f}, {outcome_down}_BUY={price_down:.4f}, "
                f"sum={sum_prices:.4f}"
            )

    def run_forever(self):
        self.load_markets()
        print("=== 开始轮询 15min Crypto 盘口（观察模式，暂不交易）===")
        try:
            while True:
                self.poll_once()
                time.sleep(self.poll_interval)
        except KeyboardInterrupt:
            print("\n收到 Ctrl+C，停止观察。")


# ------------------------
#  脚本入口
# ------------------------

def main():
    gamma_client = GammaClient()
    clob_client = ClobClient()
    watcher = MarketWatcher(
        gamma_client=gamma_client,
        clob_client=clob_client,
        poll_interval=0.5,
        sum_threshold=0.99,
        symbols=SYMBOLS,
    )
    watcher.run_forever()


if __name__ == "__main__":
    main()
