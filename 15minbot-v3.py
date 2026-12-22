import time
import asyncio
import threading
import json
from typing import Dict, List, Optional, Set
from collections import defaultdict, deque
from dataclasses import dataclass, asdict
from datetime import datetime, timedelta, timezone
from enum import Enum
import hashlib
import requests
import math
import os
from py_clob_client.client import ClobClient as TradingClobClient
from py_clob_client.clob_types import OrderArgs, OrderType
from py_clob_client.order_builder.constants import BUY, SELL

class MarketPhase(Enum):
    """市场阶段"""
    OPEN = "open"          # 开盘5分钟：波动大，统计套利好
    MIDDLE = "middle"      # 中间5分钟：稳定，做市好
    GAMMA = "gamma"        # 最后5分钟：Gamma效应
    FINAL = "final"        # 最后1分钟：风险高，不交易
    CLOSED = "closed"      # 已关闭

@dataclass
class QuickArbOpportunity:
    """快速套利机会"""
    market_slug: str
    token_up: str
    token_down: str
    ask_up: float
    ask_down: float
    sum_price: float
    deviation: float  # 1.0 - sum_price
    profit_pct: float  # deviation * 100
    liquidity_up: float
    liquidity_down: float
    timestamp: float
    phase: MarketPhase
    expected_profit_usdc: float = 0.0

@dataclass
class Position:
    """持仓记录"""
    position_id: str
    market_slug: str
    token_up: str
    token_down: str
    size_up: float  # UP token数量
    size_down: float  # DOWN token数量
    price_up: float  # 买入价
    price_down: float  # 买入价
    total_cost_usdc: float  # 总成本
    expected_profit_usdc: float  # 期望利润
    entry_time: datetime
    entry_phase: MarketPhase
    filled: bool = False
    filled_time: Optional[datetime] = None
    outcome: Optional[str] = None  # 最终结果
    redeemed: bool = False
    redeemed_time: Optional[datetime] = None
    actual_profit_usdc: Optional[float] = None
    
    def get_total_tokens(self) -> float:
        """获取总token数量（UP + DOWN）"""
        return self.size_up + self.size_down
    
    def get_cost_per_token(self) -> float:
        """计算每个token的平均成本"""
        total_tokens = self.get_total_tokens()
        return self.total_cost_usdc / total_tokens if total_tokens > 0 else 0
    
    def is_balanced(self) -> bool:
        # 两边都买了，且都>0，就当作对冲仓位
        return self.size_up > 0 and self.size_down > 0

    def calculate_profit_if_redeem(self, winning_outcome: str | None) -> float:
        # 情况 1：知道具体赢家，按严格逻辑算
        if winning_outcome in ("UP", "DOWN"):
            if winning_outcome == "UP":
                redeem_value = self.size_up * 1.0
            else:
                redeem_value = self.size_down * 1.0
            return redeem_value - self.total_cost_usdc

        # 情况 2：不知道赢家，但这是一个双边对冲仓位
        if self.is_balanced():
            # 以成对 share 数为单位，每对 redeem 1 USDC
            pair_shares = min(self.size_up, self.size_down)
            redeem_value = pair_shares * 1.0
            return redeem_value - self.total_cost_usdc

        # 情况 3：单边仓位且不知道 outcome，就保守地认为全亏掉
        return -self.total_cost_usdc


# --- Minimal client & trader stubs (dry-run friendly) ---
class GammaClient:
    def __init__(self, base_url: str = "https://gamma-api.polymarket.com"):
        self.base_url = base_url
        self.session = requests.Session()

    def get_market(self, slug: str) -> dict:
        try:
            url = f"{self.base_url}/markets/slug/{slug}"
            resp = self.session.get(url, timeout=5)
            if resp.status_code == 404:
                return {}
            resp.raise_for_status()
            return resp.json()
        except Exception:
            return {}


class ClobClient:
    class Side:
        def __init__(self, price: Optional[float] = None, size: Optional[float] = None):
            self.price = price
            self.size = size

    class Book:
        def __init__(self, bids=None, asks=None, timestamp: str = ""):
            bids = bids or []
            asks = asks or []
            # expect bids/asks as list of dicts with price/size or list of tuples
            self.bids = bids
            self.asks = asks
            self.timestamp = timestamp
            if isinstance(bids, list) and bids:
                first = bids[0]
                if isinstance(first, dict):
                    self.best_bid = ClobClient.Side(float(first.get('price', 0)), float(first.get('size', 0)))
                else:
                    self.best_bid = ClobClient.Side(float(first[0]), float(first[1]))
            else:
                self.best_bid = ClobClient.Side()

            if isinstance(asks, list) and asks:
                first = asks[0]
                if isinstance(first, dict):
                    self.best_ask = ClobClient.Side(float(first.get('price', 0)), float(first.get('size', 0)))
                else:
                    self.best_ask = ClobClient.Side(float(first[0]), float(first[1]))
            else:
                self.best_ask = ClobClient.Side()

    def __init__(self, base_url: str = "https://clob.polymarket.com"):
        self.base_url = base_url
        self.session = requests.Session()

    def get_price(self, token_id: str, side: str = "BUY") -> Optional[float]:
        """
        GET /price?token_id=...&side=BUY|SELL
        返回该 token 的最优买/卖价（side="BUY" 就是你要买入时的成交价，即最优 ask）
        """
        url = f"{self.base_url}/price"
        params = {"token_id": token_id, "side": side}
        resp = self.session.get(url, params=params, timeout=10)
        if resp.status_code == 404:
            # 市场刚建 / 剩余订单很少都有可能是 404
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

    def get_order_book(self, token_id: str) -> "ClobClient.Book":
        try:
            url = f"{self.base_url}/book"
            resp = self.session.get(url, params={'token_id': token_id}, timeout=5)
            resp.raise_for_status()
            data = resp.json()
            bids = data.get('bids', [])
            asks = data.get('asks', [])
            return ClobClient.Book(bids=bids, asks=asks, timestamp=data.get('timestamp', ''))
        except Exception:
            return ClobClient.Book()


class PolymarketTrader:
    """
    Polymarket 下单器（支持 async 调用）

    - dry_run=True  : 只做模拟下单（当前行为保持不变）
    - dry_run=False : 使用官方 py-clob-client 真正往 CLOB 发订单
    """

    def __init__(
        self,
        dry_run: bool = True,
        host: Optional[str] = None,
        chain_id: int = 137,
        signature_type: int = 1,
    ):
        self.dry_run = dry_run
        self.counter = 0  # 方便生成本地 order_id
        self.client = None  # 真实 CLOB client

        if not self.dry_run:
            # 真实交易模式：需要 py-clob-client + 环境变量
            if TradingClobClient is None:
                raise RuntimeError(
                    "py-clob-client 未安装，请先 `pip install py-clob-client` 再将 dry_run=False"
                )

            private_key = os.environ.get("POLYMARKET_PK")
            funder = os.environ.get("POLYMARKET_FUNDER")

            if not private_key or not funder:
                raise RuntimeError(
                    "真实交易需要设置环境变量 POLYMARKET_PK（钱包私钥）和 POLYMARKET_FUNDER（资金地址）"
                )

            # 默认用正式环境的 CLOB 地址
            clob_host = host or "https://clob.polymarket.com"

            # 官方示例里的初始化方式：
            self.client = TradingClobClient(
                clob_host,
                key=private_key,
                chain_id=chain_id,      # Polygon 主网是 137
                signature_type=signature_type,
                funder=funder,
            )
            # 用私钥派生 / 创建 API 凭证
            self.client.set_api_creds(self.client.create_or_derive_api_creds())

    async def place_order_async(
        self,
        token: str,
        side: str,
        price: float,
        size: float,
        post_only: bool = True,
    ) -> dict:
        """
        下单接口（保持原有签名不变）：

        token:  具体 outcome 的 token_id（字符串）
        side:   'buy' / 'sell'
        price:  0~1 之间的小数（USDC 价格）
        size:   份数（shares），注意：真实交易时必须 >= 5
        post_only: 目前只是占位，方便以后扩展 FOK / GTD 等
        """
        # dry-run 路径：保持原来的行为，方便你继续模拟
        if self.dry_run:
            await asyncio.sleep(0)  # 保持 async 语义
            self.counter += 1
            return {
                "order_id": f"dry_{self.counter}",
                "token": token,
                "side": side,
                "price": price,
                "size": size,
                "post_only": post_only,
                "dry_run": True,
            }

        # 真实交易：用同步 client，在独立线程里跑，避免阻塞事件循环
        return await asyncio.to_thread(
            self._place_order_sync, token, side, price, size, post_only
        )

    # ---------- 下面是真实交易用的同步逻辑 ----------

    def _place_order_sync(
        self,
        token: str,
        side: str,
        price: float,
        size: float,
        post_only: bool,
    ) -> dict:
        if self.client is None:
            raise RuntimeError("真实交易 client 未初始化")

        # Polymarket CLOB 强制最小下单 5 shares（网页你也看到了）
        if float(size) < 5:
            raise ValueError(
                f"Polymarket CLOB 要求每边至少 5 份 share，当前 size={size}"
            )

        # 归一化 side，并映射到 BUY / SELL 常量
        side_upper = side.upper()
        if side_upper in ("BUY", "BID"):
            side_const = BUY
        elif side_upper in ("SELL", "ASK"):
            side_const = SELL
        else:
            raise ValueError(f"不支持的 side: {side}")

        # 构造订单参数（官方示例里的 OrderArgs）
        args = OrderArgs(
            token_id=token,
            price=float(price),
            size=float(size),
            side=side_const,
            fee_rate_bps=0,  # 手续费费率，先用 0，具体可按需要调整
        )

        # 创建并签名订单
        signed_order = self.client.create_order(args)

        # 目前简单用 GTC（Good-Til-Cancelled），和你机器人逻辑兼容
        resp = self.client.post_order(signed_order, OrderType.GTC)

        self.counter += 1

        # 为了兼容后续统计，这里尽量返回统一结构
        order_id = resp.get("order_id") or resp.get("id") or f"real_{self.counter}"
        filled_size = resp.get("size") or resp.get("remainingSize") or size
        filled_price = resp.get("price") or price
        status = resp.get("status") or resp.get("state") or "unknown"

        return {
            "order_id": order_id,
            "status": status,
            "token": token,
            "side": side_upper,
            "price": float(filled_price),
            "size": float(filled_size),
            "post_only": post_only,
            "dry_run": False,
            "raw_response": resp,  # 原始返回也带上，方便调试
        }



def discover_15m_markets(gamma_client: GammaClient, symbols: List[str]) -> List[str]:
    """Use the Gamma API to discover current 15-minute up/down market slugs for given symbols.

    For each symbol try the current 15m slot and the previous slot.
    Returns a list of found slugs (may be empty).
    """
    found: List[str] = []
    now_utc = datetime.now(timezone.utc)
    base_slot = int(now_utc.timestamp() // 900) * 900
    slot_offsets = [0, -1]

    for sym in symbols:
        for offset in slot_offsets:
            ts = base_slot + offset * 900
            slug = f"{sym}-updown-15m-{ts}"
            try:
                m = gamma_client.get_market(slug)
                # gamma API returns dict; check for presence of id or outcomes
                if m and (m.get('id') or m.get('outcomes')):
                    found.append(slug)
                    print(f"[DISCOVER] found market for {sym}: {slug}")
                    break
            except Exception:
                continue

    return found


class FastRedeemArbitrageBot:
    """快速套利机器人 - 等待redeem策略"""
    
    def __init__(
        self,
        gamma_client,
        clob_client,
        trader,
        config: dict
    ):
        self.gamma_client = gamma_client
        self.clob_client = clob_client
        self.trader = trader
        self.config = config
        
        # 配置参数
        self.poll_interval = config.get('poll_interval', 0.3)  # 300ms
        self.stat_arb_threshold = config.get('stat_arb_threshold', 0.005)  # 0.5%
        self.gamma_arb_threshold = config.get('gamma_arb_threshold', 0.02)  # 2.0%
        self.min_position_usdc = config.get('min_position_usdc', 0.001)
        self.max_position_usdc = config.get('max_position_usdc', 0.05)
        self.max_total_exposure = config.get('max_total_exposure', 0.5)  # 总风险敞口
        self.cooldown_seconds = config.get('cooldown_seconds', 1.5)  # 同一市场冷却时间
        self.min_shares_per_side = config.get('min_shares_per_side', 0)  # 默认不限制，实盘开 5
        
        # 市场数据
        self.market_info = {}  # slug -> market info
        self.market_end_times = {}  # slug -> end_time
        self.market_resolved = set()  # 已结算的市场
        
        # 持仓管理
        self.positions: Dict[str, Position] = {}  # position_id -> Position
        self.market_positions: Dict[str, List[str]] = defaultdict(list)  # slug -> position_ids
        
        # 执行控制
        self.execution_locks: Dict[str, threading.Lock] = defaultdict(threading.Lock)
        self.last_trade_time: Dict[str, float] = {}
        self.recent_opportunities = deque(maxlen=100)
        
        # 统计
        self.stats = {
            'opportunities_found': 0,
            'trades_executed': 0,
            'trades_filled': 0,
            'total_invested': 0.0,
            'total_redeemed': 0.0,
            'total_profit': 0.0,
            'active_positions': 0,
            'closed_positions': 0
        }
        
        # 初始化
        print("🚀 初始化快速套利机器人 (Redeem策略)...")
        self._load_markets()
        
    def _load_markets(self):
        """加载市场信息"""
        symbols = self.config.get('markets', [])
        print(f"📈 加载 {len(symbols)} 个市场...")
        for slug in symbols:
            try:
                # Try to fetch using a few possible client methods / return shapes
                market = None

                # 1) If client exposes a convenience method (observer style)
                if hasattr(self.gamma_client, 'get_market_by_slug'):
                    try:
                        minfo = self.gamma_client.get_market_by_slug(slug)
                        # normalize to a dict-like structure
                        market = {
                            'id': getattr(minfo, 'id', None),
                            'title': getattr(minfo, 'question', None) or getattr(minfo, 'title', None) or '',
                            'outcomes': getattr(minfo, 'outcomes', None) or [],
                            'clobTokenIds': getattr(minfo, 'clob_token_ids', None) or getattr(minfo, 'clobTokenIds', None) or getattr(minfo, 'clob_tokenids', None) or []
                        }
                    except Exception:
                        market = None

                # 2) Fallback: generic get_market (returns a dict)
                if market is None:
                    try:
                        market = self.gamma_client.get_market(slug)
                    except Exception:
                        market = None

                if market:
                    # --- 1) 规范 clobTokenIds ---
                    raw_token_ids = (
                        market.get("clobTokenIds")
                        or market.get("clob_token_ids")
                        or market.get("clob_tokenids")
                        or []
                    )
                    if isinstance(raw_token_ids, str):
                        try:
                            raw_token_ids = json.loads(raw_token_ids)
                        except Exception:
                            s = raw_token_ids.strip().strip("[]")
                            raw_token_ids = [
                                part.strip().strip('"').strip("'")
                                for part in s.split(",")
                                if part.strip()
                            ]
                    market["clobTokenIds"] = [str(x) for x in (raw_token_ids or [])]

                    # --- 2) 计算结束时间 ---
                    end_time = None

                    # 2.1 优先用真正带时间的字段（有 "T" 的那种）
                    for key in ("endDateIso", "end_time_iso", "endTime", "end_time", "endAt"):
                        s = market.get(key)
                        if not s:
                            continue
                        # 只有日期（没有 'T'）的一律跳过，避免变成 00:00:00
                        if "T" not in s:
                            continue
                        try:
                            end_time = datetime.fromisoformat(s.replace("Z", "+00:00"))
                            break
                        except Exception:
                            continue

                    # 2.2 如果还是没有，并且是 15m 盘口，从 slug 算结束时间
                    if end_time is None and "-15m-" in slug:
                        try:
                            ts_part = slug.rsplit("-", 1)[1]
                            slot_ts = int(ts_part)
                            slot_start = datetime.fromtimestamp(slot_ts, tz=timezone.utc)
                            end_time = slot_start + timedelta(minutes=15)
                        except Exception as e:
                            print(f"  ⚠️ 解析 slug 时间失败 {slug}: {e}")

                    # 2.3 最后兜底：只有日期的 endDate，当成那天 00:00（仅用于“是否已经过了某天”的粗判断）
                    if end_time is None:
                        s = market.get("endDate")
                        if s:
                            try:
                                end_time = datetime.fromisoformat(s).replace(tzinfo=timezone.utc)
                            except Exception as e:
                                print(f"  ⚠️ 解析 endDate 失败 {slug}: {s} ({e})")

                    if end_time is not None:
                        self.market_end_times[slug] = end_time

                    # --- 3) 保存并打印信息 ---
                    self.market_info[slug] = market
                    name = (
                        market.get("title")
                        or market.get("question")
                        or market.get("slug")
                        or slug
                    )
                    print(f"  ✓ {slug}: {name}")
                    print(f"     结束时间: {self.market_end_times.get(slug)}")
                else:
                    print(f"  ✗ {slug}: not found or malformed response")

            except Exception as e:
                print(f"  ✗ {slug}: {e}")
    
    def _get_market_phase(self, slug: str) -> MarketPhase:
        """获取市场当前阶段"""
        if slug in self.market_resolved:
            return MarketPhase.CLOSED
            
        end_time = self.market_end_times.get(slug)
        if not end_time:
            return MarketPhase.MIDDLE  # 默认

        # 统一转换到 UTC
        if end_time.tzinfo is None:
            end_time_utc = end_time.replace(tzinfo=timezone.utc)
        else:
            end_time_utc = end_time.astimezone(timezone.utc)

        now = datetime.now(timezone.utc)

        if now >= end_time_utc:
            # 市场已结束但未结算
            return MarketPhase.FINAL

        time_left = (end_time_utc - now).total_seconds()

        if time_left <= 60:
            return MarketPhase.FINAL
        elif time_left <= 300:
            return MarketPhase.GAMMA
        elif time_left <= 600:
            return MarketPhase.MIDDLE
        else:
            return MarketPhase.OPEN

    
    def _calculate_position_size(self, opportunity: QuickArbOpportunity) -> float:
        """智能计算仓位大小"""
        base_size = self.max_position_usdc
        
        # 1. 根据市场阶段调整
        if opportunity.phase == MarketPhase.OPEN:
            # 开盘阶段：中等仓位，高波动
            size = base_size * 0.6
        elif opportunity.phase == MarketPhase.MIDDLE:
            # 中间阶段：较大仓位，稳定
            size = base_size * 0.8
        elif opportunity.phase == MarketPhase.GAMMA:
            # Gamma阶段：较小仓位，高Gamma风险
            size = base_size * 0.4
        else:
            return 0.0  # 其他阶段不交易
        
        # 2. 根据套利空间调整
        if opportunity.deviation > 0.02:  # >2%
            size *= 1.2  # 更大仓位
        elif opportunity.deviation > 0.01:  # 1-2%
            size *= 1.0
        elif opportunity.deviation > 0.005:  # 0.5-1%
            size *= 0.8  # 较小仓位
        else:
            size *= 0.5  # 很小仓位
        
        # 3. 根据流动性调整（不超过流动性的30%）
        min_liquidity = min(opportunity.liquidity_up, opportunity.liquidity_down)
        liquidity_limit = min_liquidity * 0.3
        size = min(size, liquidity_limit)
        
        # 4. 单笔的最小/最大限制
        size = max(self.min_position_usdc, min(size, self.max_position_usdc))
        return size
    
    def _detect_arbitrage_opportunity(self, slug: str) -> Optional[QuickArbOpportunity]:
        """检测套利机会：用 /price 拿最优买价"""
        try:
            market = self.market_info.get(slug)
            if not market:
                return None

            clob_ids = market.get('clobTokenIds') or market.get('clob_token_ids') or []
            if not clob_ids or len(clob_ids) < 2:
                return None

            token_up = clob_ids[0]
            token_down = clob_ids[1]

            # 关键：直接用 /price 拿 BUY 价（也就是最优 ask）
            ask_up = self.clob_client.get_price(token_up, side="BUY")
            ask_down = self.clob_client.get_price(token_down, side="BUY")

            # 有一边没价就先不做
            if ask_up is None or ask_down is None:
                return None

            sum_price = ask_up + ask_down
            deviation = 1.0 - sum_price

            # 市场阶段
            phase = self._get_market_phase(slug)
            if phase in [MarketPhase.FINAL, MarketPhase.CLOSED]:
                return None  # 最后1分钟或已关不做

            # 阈值：和你原来的逻辑一样
            if phase == MarketPhase.OPEN:
                threshold = self.stat_arb_threshold
            elif phase == MarketPhase.GAMMA:
                threshold = self.gamma_arb_threshold
            else:
                threshold = self.stat_arb_threshold

            print(f"[DEBUG] {slug} phase={phase.value} ask_up={ask_up:.4f} "
                  f"ask_down={ask_down:.4f} sum={sum_price:.4f} dev={deviation:.4%}")


            if deviation > threshold:
                # 暂时先不强依赖 orderbook 的 size，当作“流动性足够”
                liquidity_up = 1.0
                liquidity_down = 1.0

                # 预估每 1 USDC 的利润（简单版）
                profit_per_usdc = deviation / sum_price if sum_price > 0 else 0.0

                return QuickArbOpportunity(
                    market_slug=slug,
                    token_up=token_up,
                    token_down=token_down,
                    ask_up=ask_up,
                    ask_down=ask_down,
                    sum_price=sum_price,
                    deviation=deviation,
                    profit_pct=deviation * 100,
                    liquidity_up=liquidity_up,
                    liquidity_down=liquidity_down,
                    timestamp=time.time(),
                    phase=phase,
                    expected_profit_usdc=profit_per_usdc * self.max_position_usdc,
                )
            
        except Exception:
            # 出现异常当作没有机会，静默跳过
            return None
  
    async def _execute_arbitrage_trade(self, opportunity: QuickArbOpportunity):
        """执行套利交易"""
        slug = opportunity.market_slug
        
        # 获取锁，防止重复执行
        with self.execution_locks[slug]:
            # 检查冷却时间
            last_time = self.last_trade_time.get(slug, 0)
            if time.time() - last_time < self.cooldown_seconds:
                return
            
            # 计算仓位大小
            position_size = self._calculate_position_size(opportunity)
            if position_size < self.min_position_usdc:
                return
            
            # 计算token数量
            # 计算 token 数量（shares）
            if opportunity.ask_up <= 0 or opportunity.ask_down <= 0:
                return

            # 先按预算算“理想 shares”
            shares_up = position_size / opportunity.ask_up
            shares_down = position_size / opportunity.ask_down

            # 应用每边最少 shares 限制
            min_shares = getattr(self, "min_shares_per_side", 0)
            if min_shares > 0:
                shares_up = max(min_shares, shares_up)
                shares_down = max(min_shares, shares_down)

            # 向上取整成整数股
            shares_up = math.ceil(shares_up)
            shares_down = math.ceil(shares_down)

            # 用整数 shares 计算真实成本
            cost_up = shares_up * opportunity.ask_up
            cost_down = shares_down * opportunity.ask_down
            total_cost_usdc = cost_up + cost_down

            # 额外检查总风险敞口（用真实成本做最后拦截）
            current_exposure = sum(
                p.total_cost_usdc
                for p in self.positions.values()
                if not p.redeemed
            )

            if current_exposure + total_cost_usdc > self.max_total_exposure:
                print(
                    f"[RISK] 总风险敞口 {current_exposure:.2f} + 本次 {total_cost_usdc:.2f} "
                    f"> 上限 {self.max_total_exposure:.2f}，跳过本次交易"
                )
                return
            
            # 创建持仓记录
            position_id = f"pos_{slug}_{int(time.time()*1000)}_{hashlib.md5(str(opportunity).encode()).hexdigest()[:8]}"
            position = Position(
                position_id=position_id,
                market_slug=slug,
                token_up=opportunity.token_up,
                token_down=opportunity.token_down,
                size_up=shares_up,
                size_down=shares_down,
                price_up=opportunity.ask_up,
                price_down=opportunity.ask_down,
                total_cost_usdc=total_cost_usdc,
                # 按“配对数 * 每对套利空间”粗略估个期望利润
                expected_profit_usdc=min(shares_up, shares_down) * opportunity.deviation,
                entry_time=datetime.now(),
                entry_phase=opportunity.phase,
                filled=False
            )
            
            # 显示交易信息
            print(f"\n⚡ [执行套利] {slug}")
            print(f"   阶段: {opportunity.phase.value}")
            print(f"   买入价: UP={opportunity.ask_up:.4f}, DOWN={opportunity.ask_down:.4f}")
            print(f"   总价: {opportunity.sum_price:.4f} (偏差: {opportunity.deviation:.4f})")
            print(f"   预期利润: {opportunity.profit_pct:.2f}%")
            print(f"   仓位: ~{cost_up:.4f} / {cost_down:.4f} USDC (UP/DOWN)")
            print(f"   约 {shares_up} / {shares_down} shares")
            print(f"   期望利润: {position.expected_profit_usdc:.6f} USDC")
            print(f"   持仓ID: {position_id}")
            
            try:
                # 快速同时下单（使用asyncio.gather并行执行）
                tasks = [
                    self._place_order_with_retry(
                        token=opportunity.token_up,
                        side='buy',
                        price=opportunity.ask_up,
                        size=shares_up,  # ✅ 用 shares 下单
                        position_id=position_id,
                        is_up=True
                    ),
                    self._place_order_with_retry(
                        token=opportunity.token_down,
                        side='buy',
                        price=opportunity.ask_down,
                        size=shares_down,  # ✅ 用 shares 下单
                        position_id=position_id,
                        is_up=False
                    )
                ]
                
                results = await asyncio.gather(*tasks, return_exceptions=True)
                
                # 检查结果
                success_up = not isinstance(results[0], Exception) if results[0] else False
                success_down = not isinstance(results[1], Exception) if results[1] else False
                
                if success_up and success_down:
                    position.filled = True
                    position.filled_time = datetime.now()
                    print(f"✅ 双边订单成交: {position_id}")
                    
                    # 保存持仓
                    self.positions[position_id] = position
                    self.market_positions[slug].append(position_id)
                    
                    # 更新统计
                    self.stats['trades_executed'] += 1
                    self.stats['trades_filled'] += 1
                    self.stats['total_invested'] += position.total_cost_usdc
                    self.stats['active_positions'] += 1
                    
                    # 保存记录
                    self._save_position(position)
                    
                elif success_up or success_down:
                    print(f"⚠️  仅单边成交: {position_id}")
                    # 取消另一边的订单
                    # 这里需要实现取消订单的逻辑
                else:
                    print(f"❌ 双边订单都失败: {position_id}")
                
                # 更新最后交易时间
                self.last_trade_time[slug] = time.time()
                self.stats['opportunities_found'] += 1
                
            except Exception as e:
                print(f"[ERROR] 交易执行失败 {slug}: {e}")
    
    async def _place_order_with_retry(self, token: str, side: str, price: float, 
                                    size: float, position_id: str, is_up: bool, 
                                    max_retries: int = 2):
        """下单带重试"""
        for attempt in range(max_retries):
            try:
                # 实际下单逻辑
                order_result = await self.trader.place_order_async(
                    token=token,
                    side=side,
                    price=price,
                    size=size
                )
                return order_result
            except Exception as e:
                if attempt < max_retries - 1:
                    await asyncio.sleep(0.1)  # 短暂等待后重试
                else:
                    raise e
    
    def _is_market_resolved(self, market: dict) -> bool:
        """
        尝试从 Gamma 返回的 market 里判断是否已 resolved。
        尽量兼容多种字段写法。
        """
        # 1. 有些数据源可能真的有 resolved: true/false
        if "resolved" in market:
            try:
                return bool(market["resolved"])
            except Exception:
                pass

        # 2. 更常见的是 umaResolutionStatus / uma_resolution_status
        status = (
            market.get("umaResolutionStatus")
            or market.get("uma_resolution_status")
            or market.get("resolutionStatus")
        )

        if isinstance(status, str):
            s = status.lower()
            # 只要包含 "resolv" 字样就当它 resolved 了
            return "resolv" in s or s in ("settled", "closed")

        return False

    def _check_market_resolutions(self):
        """检查市场结果并redeem"""
        for slug in list(self.market_info.keys()):
            if slug in self.market_resolved:
                continue
                
            end_time = self.market_end_times.get(slug)
            if not end_time:
                continue

            # 统一用 end_time 的时区来取当前时间
            if end_time.tzinfo is not None:
                now = datetime.now(end_time.tzinfo)
            else:
                now = datetime.now()

            # 结束时间 + 5 分钟前先不查
            if now <= end_time + timedelta(minutes=5):
                continue

            #now_utc = datetime.now(timezone.utc)
            if now > end_time + timedelta(minutes=5):
                # 市场结束5分钟后，尝试获取结果
                try:
                    market = self.gamma_client.get_market(slug)
                    if not market:
                        continue

                    if not self._is_market_resolved(market):
                        # 还没结算，下一轮再看
                        continue

                    outcome = market.get("outcome")

                    # 如果拿不到明确的 UP/DOWN，就先传 None，按对冲逻辑结算
                    if outcome is None or outcome.upper() not in ("UP", "DOWN"):
                        print(f"[WARN] 市场已resolved但 outcome 字段缺失/未知: {slug}, outcome={outcome}，按对冲假设结算")
                        winning_outcome = None
                    else:
                        winning_outcome = outcome.upper()

                    self.market_resolved.add(slug)
                    print(f"🏁 市场已resolved: {slug}, 使用 winning_outcome={winning_outcome}")
                    self._redeem_positions_for_market(slug, winning_outcome)

                        
                except Exception as e:
                    print(f"[ERROR] 获取市场结果失败 {slug}: {e}")
    
    def _redeem_positions_for_market(self, slug: str, winning_outcome: str):
        """Redeem特定市场的所有持仓"""
        if slug not in self.market_positions:
            return
            
        position_ids = self.market_positions[slug]
        for position_id in position_ids:
            if position_id in self.positions:
                position = self.positions[position_id]
                if not position.redeemed:
                    self._redeem_position(position, winning_outcome)
    
    def _redeem_position(self, position: Position, winning_outcome: str):
        """Redeem单个持仓"""
        try:
            # 计算实际利润
            actual_profit = position.calculate_profit_if_redeem(winning_outcome)
            
            # 更新持仓状态
            position.outcome = winning_outcome
            position.redeemed = True
            position.redeemed_time = datetime.now()
            position.actual_profit_usdc = actual_profit
            
            # 显示结果
            profit_color = "🟢" if actual_profit > 0 else "🔴" if actual_profit < 0 else "⚪"
            print(f"\n{profit_color} [Redeem完成] {position.market_slug}")
            print(f"   持仓ID: {position.position_id}")
            print(f"   结果: {winning_outcome}")
            print(f"   成本: {position.total_cost_usdc:.6f} USDC")
            print(f"   利润: {actual_profit:.6f} USDC")
            print(f"   收益率: {(actual_profit/position.total_cost_usdc*100):.2f}%")
            print(f"   持有时间: {(position.redeemed_time - position.entry_time).total_seconds():.0f}秒")
            
            # 更新统计
            self.stats['total_redeemed'] += (position.total_cost_usdc + actual_profit)
            self.stats['total_profit'] += actual_profit
            self.stats['active_positions'] -= 1
            self.stats['closed_positions'] += 1
            
            # 更新记录
            self._save_position(position)
            
        except Exception as e:
            print(f"[ERROR] Redeem失败 {position.position_id}: {e}")
    
    def _save_position(self, position: Position):
        """保存持仓记录到文件"""
        try:
            filename = f"positions_{datetime.now().strftime('%Y%m%d')}.json"

            try:
                with open(filename, 'r') as f:
                    positions_data = json.load(f)
            except:
                positions_data = []

            position_dict = asdict(position)
            position_dict['entry_time'] = position.entry_time.isoformat()
            if position.filled_time:
                position_dict['filled_time'] = position.filled_time.isoformat()
            if position.redeemed_time:
                position_dict['redeemed_time'] = position.redeemed_time.isoformat()

            # ✅ 关键：把枚举转成字符串
            if isinstance(position.entry_phase, MarketPhase):
                position_dict['entry_phase'] = position.entry_phase.value

            positions_data.append(position_dict)

            with open(filename, 'w') as f:
                json.dump(positions_data, f, indent=2, ensure_ascii=False)

        except Exception as e:
            print(f"[ERROR] 保存持仓记录失败: {e}")

    
    def _display_stats(self):
        """显示统计信息"""
        total_positions = len(self.positions)
        active_positions = sum(1 for p in self.positions.values() if not p.redeemed)
        total_invested = sum(p.total_cost_usdc for p in self.positions.values())
        total_profit = sum(p.actual_profit_usdc or 0 for p in self.positions.values() if p.redeemed)
        
        print("\n" + "="*70)
        print("📊 实时统计")
        print("="*70)
        print(f"🎯 发现机会: {self.stats['opportunities_found']}")
        print(f"⚡ 执行交易: {self.stats['trades_executed']}")
        print(f"✅ 成交交易: {self.stats['trades_filled']}")
        print(f"📈 活跃持仓: {active_positions}")
        print(f"💰 总投入: {total_invested:.6f} USDC")
        print(f"💹 总利润: {total_profit:.6f} USDC")
        
        if total_invested > 0:
            roi = (total_profit / total_invested) * 100
            print(f"📊 ROI: {roi:.2f}%")
        
        # 显示最近的持仓
        if active_positions > 0:
            print(f"\n📦 活跃持仓 ({active_positions}个):")
            recent_positions = sorted(
                [p for p in self.positions.values() if not p.redeemed],
                key=lambda x: x.entry_time,
                reverse=True
            )[:5]
            
            for pos in recent_positions:
                market_phase = self._get_market_phase(pos.market_slug).value
                print(f"   • {pos.market_slug} [{market_phase}] - {pos.expected_profit_usdc:.6f} USDC")
        
        print("="*70)
    
    async def run(self):
        """主运行循环"""
        print("\n🚀 启动快速套利机器人 (Redeem策略)")
        print("策略: 买入双边，等待事件结束后redeem")
        print(f"轮询间隔: {self.poll_interval}秒")
        print(f"统计套利阈值: {self.stat_arb_threshold*100:.1f}%")
        print(f"Gamma套利阈值: {self.gamma_arb_threshold*100:.1f}%")
        print(f"最大单笔仓位: {self.max_position_usdc} USDC")
        print(f"冷却时间: {self.cooldown_seconds}秒")
        
        last_stats_display = time.time()
        
        while True:
            try:
                current_time = time.time()
                
                # 1. 检查市场结果
                self._check_market_resolutions()
                
                # 2. 扫描所有市场寻找机会
                for slug in list(self.market_info.keys()):
                    if slug in self.market_resolved:
                        continue
                    
                    phase = self._get_market_phase(slug)
                    if phase == MarketPhase.FINAL:
                        continue  # 最后1分钟不交易
                    
                    # 快速检测机会
                    opportunity = self._detect_arbitrage_opportunity(slug)
                    if opportunity:
                        # 异步执行交易
                        asyncio.create_task(self._execute_arbitrage_trade(opportunity))
                
                # 3. 定期显示统计
                if current_time - last_stats_display > 10:  # 每10秒显示一次
                    self._display_stats()
                    last_stats_display = current_time
                
                # 4. 休眠
                await asyncio.sleep(self.poll_interval)
                
            except KeyboardInterrupt:
                print("\n🛑 用户中断，保存数据...")
                break
            except Exception as e:
                print(f"[ERROR] 主循环异常: {e}")
                await asyncio.sleep(1)

# 配置示例
CONFIG = {
    'poll_interval': 0.3,  # 300ms轮询
    'stat_arb_threshold': 0.005,  # 0.5%统计套利
    'gamma_arb_threshold': 0.02,  # 2.0%Gamma套利
    'min_position_usdc': 0.001,
    'max_position_usdc': 4.5,  # 每边最大仓位
    'max_total_exposure': 20.0,  # 总风险敞口
    'cooldown_seconds': 1.5,  # 同一市场冷却时间
    'min_shares_per_side': 5,
    'markets': [
        'ETH-25AUG24-2400-C',
        'BTC-25AUG24-62000-C',
        'SPX-30AUG24-5500-C'
    ]
}

# 使用示例
async def main():
    # 初始化客户端
    gamma_client = GammaClient()
    clob_client = ClobClient()
    # dry-run trader for testing
    trader = PolymarketTrader(dry_run=True)
    #trader = PolymarketTrader(dry_run=False)
    
    # 创建机器人
    # discover current 15m markets for the common crypto symbols and override config if found
    #symbols_to_try = ['btc', 'eth', 'sol', 'xrp']
    symbols_to_try = ['btc']
    discovered = discover_15m_markets(gamma_client, symbols_to_try)
    if discovered:
        print(f"[MAIN] overriding CONFIG['markets'] with discovered 15m slugs: {discovered}")
        CONFIG['markets'] = discovered

    bot = FastRedeemArbitrageBot(
        gamma_client=gamma_client,
        clob_client=clob_client,
        trader=trader,
        config=CONFIG
    )
    
    # 运行
    await bot.run()

if __name__ == "__main__":
    asyncio.run(main())