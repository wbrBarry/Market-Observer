import time
import requests
import json
from dataclasses import dataclass
from typing import List, Dict, Optional

# ------------------------
#  配置区：你可以改的参数
# ------------------------

GAMMA_BASE_URL = "https://gamma-api.polymarket.com"
CLOB_BASE_URL = "https://clob.polymarket.com"

# 这里先手动写死几个你关心的市场 slug
# slug 的获取方式：打开某个 Polymarket 市场页面，URL 里 /market/ 后面那段就是 slug
# 例如：https://polymarket.com/event/fed-decision-in-october?tid=xxx  -> slug = "fed-decision-in-october"
# 对于 15 分钟 crypto 市场，你可以以后把对应的 slug 填进来
TARGET_MARKET_SLUGS = [
    "sol-updown-15m-1763555400",
    "btc-updown-15m-1763555400",
    "eth-updown-15m-1763555400",
    "xrp-updown-15m-1763555400"
]

# 轮询间隔（秒）
POLL_INTERVAL_SECONDS = 3

# 用于标记“疑似套利机会”的阈值：如果 up_ask + down_ask < THRESHOLD 就高亮
SUM_ASK_THRESHOLD = 0.99


# ------------------------
#  数据结构定义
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
#  Gamma API 客户端
# ------------------------

class GammaClient:
    def __init__(self, base_url: str = GAMMA_BASE_URL):
        self.base_url = base_url
        self.session = requests.Session()

    def get_market_by_slug(self, slug: str) -> MarketInfo:
        """
        调用 Gamma API: GET /markets/slug/{slug}
        文档: https://gamma-api.polymarket.com/markets/slug/... (见官方 How to Fetch Markets by slug):contentReference[oaicite:4]{index=4}
        """
        url = f"{self.base_url}/markets/slug/{slug}"
        resp = self.session.get(url, timeout=10)
        resp.raise_for_status()
        data = resp.json()

        market_id = data["id"]
        question = data.get("question") or data.get("title") or "N/A"

        # -------- 1) 处理 outcomes --------
        raw_outcomes = data.get("shortOutcomes") or data.get("outcomes")

        outcomes: List[str] = []
        if isinstance(raw_outcomes, list):
            # 已经是数组，直接转成字符串
            outcomes = [str(x) for x in raw_outcomes]
        elif isinstance(raw_outcomes, str):
            # 可能是 '["Up","Down"]' 这种 JSON 字符串
            try:
                parsed = json.loads(raw_outcomes)
                if isinstance(parsed, list):
                    outcomes = [str(x) for x in parsed]
                else:
                    # 兜底：退回到逗号切分
                    outcomes = [s.strip().strip('"') for s in raw_outcomes.split(",")]
            except json.JSONDecodeError:
                # 兜底：退回到逗号切分
                outcomes = [s.strip().strip('"') for s in raw_outcomes.split(",")]
        else:
            outcomes = []

        # -------- 2) 处理 clob_token_ids --------
        raw_token_ids = data.get("clobTokenIds") or ""

        clob_token_ids: List[str] = []
        if isinstance(raw_token_ids, list):
            clob_token_ids = [str(x) for x in raw_token_ids]
        elif isinstance(raw_token_ids, str):
            # 可能是 '["123","456"]' 这种 JSON 字符串
            try:
                parsed = json.loads(raw_token_ids)
                if isinstance(parsed, list):
                    clob_token_ids = [str(x) for x in parsed]
                else:
                    clob_token_ids = [s.strip().strip('"') for s in raw_token_ids.split(",") if s.strip()]
            except json.JSONDecodeError:
                clob_token_ids = [s.strip().strip('"') for s in raw_token_ids.split(",") if s.strip()]
        else:
            clob_token_ids = []

        if len(clob_token_ids) != len(outcomes):
            print(
                f"[WARN] outcomes 数量({len(outcomes)}) 与 clob_token_ids 数量({len(clob_token_ids)}) 不一致，"
                f"slug={slug}"
            )

        return MarketInfo(
            id=market_id,
            question=question,
            outcomes=outcomes,
            clob_token_ids=clob_token_ids,
        )


# ------------------------
#  CLOB API 客户端
# ------------------------

class ClobClient:
    def __init__(self, base_url: str = CLOB_BASE_URL):
        self.base_url = base_url
        self.session = requests.Session()

    def get_order_book(self, token_id: str) -> OrderBookSnapshot:
        """
        调用 CLOB API: GET /book?token_id=...
        文档: https://clob.polymarket.com/book :contentReference[oaicite:6]{index=6}
        """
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
            # bids 中 price 通常是字符串，这里转 float
            best_bid = OrderBookSide(price=float(bids[0]["price"]), size=float(bids[0]["size"]))
        if asks:
            best_ask = OrderBookSide(price=float(asks[0]["price"]), size=float(asks[0]["size"]))

        timestamp = data.get("timestamp", "")

        return OrderBookSnapshot(
            token_id=token_id,
            best_bid=best_bid,
            best_ask=best_ask,
            timestamp=timestamp,
        )
    
    def get_price(self, token_id: str, side: str = "BUY") -> Optional[float]:
        """
        调用 CLOB API: GET /price?token_id=...&side=BUY|SELL
        文档: https://docs.polymarket.com/developers/CLOB/prices-books/get-price :contentReference[oaicite:3]{index=3}
        """
        url = f"{self.base_url}/price"
        params = {"token_id": token_id, "side": side}
        resp = self.session.get(url, params=params, timeout=10)
        if resp.status_code == 404:
            # 还没有任何成交/挂单时，可能 404，直接返回 None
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
#  观察者：管理市场 & 轮询
# ------------------------

class MarketWatcher:
    def __init__(
        self,
        gamma_client: GammaClient,
        clob_client: ClobClient,
        market_slugs: List[str],
        poll_interval: int = POLL_INTERVAL_SECONDS,
        sum_threshold: float = SUM_ASK_THRESHOLD,
    ):
        self.gamma_client = gamma_client
        self.clob_client = clob_client
        self.market_slugs = market_slugs
        self.poll_interval = poll_interval
        self.sum_threshold = sum_threshold
        self.markets: Dict[str, MarketInfo] = {}  # slug -> MarketInfo

    def load_markets(self):
        """
        启动时调用一次，根据 slug 从 Gamma 拉取市场的基本信息和 token_id。
        """
        print("=== 初始化市场信息（通过 Gamma）===")
        for slug in self.market_slugs:
            try:
                market = self.gamma_client.get_market_by_slug(slug)
                self.markets[slug] = market
                print(f"[OK] slug={slug}")
                print(f"     question = {market.question}")
                print(f"     outcomes = {market.outcomes}")
                print(f"     clob_token_ids = {market.clob_token_ids}")
            except Exception as e:
                print(f"[ERROR] 获取市场失败 slug={slug}, err={e}")

        print("=== 初始化完成 ===\n")

    def poll_once(self):
        """
        轮询一次：对每个市场，拉 up/down 的订单簿，计算 sum(best_ask)。
        """
        for slug, market in self.markets.items():
            if len(market.clob_token_ids) < 2:
                print(f"[WARN] 市场 outcomes < 2，暂时跳过 slug={slug}")
                continue

            # 假设：clob_token_ids[0] 对应 outcomes[0]，clob_token_ids[1] 对应 outcomes[1]
            # 对于 2-outcome 的 15 分钟涨/跌市场，这个假设通常成立
            token_up = market.clob_token_ids[0]
            token_down = market.clob_token_ids[1]
            outcome_up = market.outcomes[0] if len(market.outcomes) > 0 else "Outcome0"
            outcome_down = market.outcomes[1] if len(market.outcomes) > 1 else "Outcome1"

            # Use Book for data
            try:
                book_up = self.clob_client.get_order_book(token_up)
                book_down = self.clob_client.get_order_book(token_down)
            except Exception as e:
                print(f"[ERROR] 拉订单簿失败 slug={slug}, err={e}")
                continue

            ask_up = book_up.best_ask.price if book_up.best_ask is not None else None
            ask_down = book_down.best_ask.price if book_down.best_ask is not None else None

            if ask_up is None or ask_down is None:
                print(f"[INFO] 有一边没有有效的 ask，slug={slug}, up_ask={ask_up}, down_ask={ask_down}")
                continue

            sum_asks = ask_up + ask_down

            '''
            # 简单的输出格式，你可以后面改成写 CSV 或 JSON
            flag = "  "
            if sum_asks < self.sum_threshold:
                flag = "!!"  # 标记为“疑似套利机会”

            print(
                f"{flag} slug={slug} | "
                f"{outcome_up}_ask={ask_up:.4f}, {outcome_down}_ask={ask_down:.4f}, "
                f"sum={sum_asks:.4f}"
            )
            '''

            # Use Price for data
            try:
                price_up = self.clob_client.get_price(token_up, side="BUY")   # 我想买 Up，要付多少钱
                price_down = self.clob_client.get_price(token_down, side="BUY")
            except Exception as e:
                print(f"[ERROR] 拉订单簿失败 slug={slug}, err={e}")
                continue

            if price_up is None or price_down is None:
                print(f"[INFO] 有一边没有有效价格 slug={slug}, up={price_up}, down={price_down}")
                continue

            sum_prices = price_up + price_down

            flag = "  "
            if sum_prices < self.sum_threshold:
                flag = "!!"

            print(
                f"{flag} slug={slug} | "
                f"{outcome_up}_BUY={price_up:.4f}, {outcome_down}_BUY={price_down:.4f}, "
                f"sum={sum_prices:.4f}"
            )

    def run_forever(self):
        """
        主循环：不停轮询，直到你 Ctrl+C 结束程序。
        """
        self.load_markets()

        print("=== 开始轮询订单簿（观察模式，暂不交易）===")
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
    if not TARGET_MARKET_SLUGS:
        print("请先在 TARGET_MARKET_SLUGS 里填入至少一个市场的 slug 再运行。")
        return

    gamma_client = GammaClient()
    clob_client = ClobClient()
    watcher = MarketWatcher(
        gamma_client=gamma_client,
        clob_client=clob_client,
        market_slugs=TARGET_MARKET_SLUGS,
    )
    watcher.run_forever()


if __name__ == "__main__":
    main()
