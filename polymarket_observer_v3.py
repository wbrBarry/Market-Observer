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
#  CLOB API 客户端（用 /price 为主）
# ------------------------

class ClobClient:
    def __init__(self, base_url: str = CLOB_BASE_URL):
        self.base_url = base_url
        self.session = requests.Session()

    def get_price(self, token_id: str, side: str = "BUY") -> Optional[float]:
        """
        GET /price?token_id=...&side=BUY|SELL
        """
        url = f"{self.base_url}/price"
        params = {"token_id": token_id, "side": side}
        resp = self.session.get(url, params=params, timeout=10)
        if resp.status_code == 404:
            # 市场刚建 / 已经没价 等情况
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
        self.current_slot_ts: Optional[int] = None  # 当前跟踪的 15min 档位时间戳

    # ---- 时间槽工具函数 ----

    def _current_15m_slot_ts(self) -> int:
        """
        当前 UTC 时间向下取整到 15 分钟档位，返回该档位的 Unix 时间戳（秒）。
        15 分钟 = 900 秒。
        """
        now_utc = datetime.now(timezone.utc)
        return int(now_utc.timestamp() // 900) * 900

    # ---- 按指定 slot 载入对应 15min 盘 ----

    def _load_markets_for_slot(self, slot_ts: int):
        """
        根据给定的 15 分钟档位时间戳，为每个 symbol 构造 slug，
        用 /markets/slug 拉取 MarketInfo。
        """
        human_time = datetime.fromtimestamp(slot_ts, tz=timezone.utc)
        print(
            f"=== 初始化市场信息（slot_ts={slot_ts}, "
            f"{human_time.strftime('%Y-%m-%d %H:%M:%S %Z')}） ==="
        )

        self.markets.clear()

        for sym in self.symbols:
            slug = f"{sym}-updown-15m-{slot_ts}"
            try:
                m = self.gamma_client.get_market_by_slug(slug)
                self.markets[slug] = m
                print(f"[OK] symbol={sym} 使用 slug={slug}")
                print(f"     question = {m.question}")
                print(f"     outcomes = {m.outcomes}")
                print(f"     clob_token_ids = {m.clob_token_ids}")
            except requests.HTTPError as e:
                # 如果这一档这个 symbol 暂时没有盘，就先跳过
                if e.response is not None and e.response.status_code == 404:
                    print(f"[WARN] symbol={sym} 对应 slug={slug} 暂不存在 (404)，跳过。")
                else:
                    print(f"[ERROR] 拉市场失败 symbol={sym}, slug={slug}, err={e}")
            except Exception as e:
                print(f"[ERROR] 拉市场失败 symbol={sym}, slug={slug}, err={e}")

        if not self.markets:
            print("[WARN] 当前 slot 没有任何 15min crypto 市场。")

        print("=== 初始化完成 ===\n")

    def _refresh_markets_if_slot_changed(self):
        """
        每次轮询前调用：
        - 计算当前时间对应的 15min 档位；
        - 如果和上一次不同，则重新加载对应 slot 的市场。
        """
        new_slot = self._current_15m_slot_ts()
        if self.current_slot_ts is None:
            # 第一次启动
            self.current_slot_ts = new_slot
            self._load_markets_for_slot(new_slot)
        elif new_slot != self.current_slot_ts:
            # 说明 15 分钟过去了，进入了新的档位
            print(
                f"\n=== 检测到 15min 档位切换：{self.current_slot_ts} -> {new_slot}，重新加载市场 ==="
            )
            self.current_slot_ts = new_slot
            self._load_markets_for_slot(new_slot)

    # ---- 轮询一次：只看 /price ----

    def poll_once(self):
        for slug, market in self.markets.items():
            if len(market.clob_token_ids) < 2:
                print(f"[WARN] 市场 outcomes < 2，跳过 slug={slug}")
                continue

            token_up = market.clob_token_ids[0]
            token_down = market.clob_token_ids[1]
            outcome_up = market.outcomes[0] if len(market.outcomes) > 0 else "Up"
            outcome_down = market.outcomes[1] if len(market.outcomes) > 1 else "Down"

            try:
                up_buy = self.clob_client.get_price(token_up, side="BUY")
                down_buy = self.clob_client.get_price(token_down, side="BUY")
            except Exception as e:
                print(f"[ERROR] 拉价格失败 slug={slug}, err={e}")
                continue

            if up_buy is None or down_buy is None:
                print(
                    f"[INFO] 有一边没有价格 slug={slug}, "
                    f"{outcome_up}_BUY={up_buy}, {outcome_down}_BUY={down_buy}"
                )
                continue

            s = up_buy + down_buy
            flag = "!!" if s < self.sum_threshold else "  "

            print(
                f"{flag} [PRICE] slug={slug} | "
                f"{outcome_up}_BUY={up_buy:.4f}, {outcome_down}_BUY={down_buy:.4f}, "
                f"sum={s:.4f}"
            )

    # ---- 主循环 ----

    def run_forever(self):
        print("=== 启动 15min Crypto 观察者（自动跟随档位滚动）===")
        try:
            while True:
                # 1. 每轮都先检查当前 15min 档位是否发生变化
                self._refresh_markets_if_slot_changed()

                # 2. 对当前 slot 加载到的市场做一次价格轮询
                if self.markets:
                    self.poll_once()
                else:
                    print("[INFO] 当前 slot 暂无可用市场，等待下一个 slot...")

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
        poll_interval=POLL_INTERVAL_SECONDS,
        sum_threshold=SUM_PRICE_THRESHOLD,
        symbols=SYMBOLS,
    )
    watcher.run_forever()


if __name__ == "__main__":
    main()
