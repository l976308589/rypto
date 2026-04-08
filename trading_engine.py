#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
基于原回测策略的实盘交易系统 - 生产优化版
与历史回测策略完全一致，用于真实市场交易
优化特性：
1. 日志轮转（防止日志爆满）
2. 异常熔断（连续出错暂停交易）
3. 配置热加载（不改代码动态调整参数）
4. 通知增强（钉钉/Telegram 报警）
5. 交易所服务器时间同步
6. 原子化状态文件读写
7. 订单重试机制
"""

import asyncio
import logging
import json
import math
import os
import hashlib
import shutil
import tempfile
import fcntl
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any
from pathlib import Path
from contextlib import contextmanager
import time
import threading
from concurrent.futures import ThreadPoolExecutor

import pandas as pd
import numpy as np
import ccxt.async_support as ccxt_async
from decimal import Decimal, ROUND_DOWN

try:
    import aiohttp
    AIOHTTP_AVAILABLE = True
except ImportError:
    AIOHTTP_AVAILABLE = False
    print("⚠️  aiohttp 未安装，钉钉/Telegram 通知将使用同步请求")

# ==================== 配置管理 ====================

class ConfigManager:
    """配置管理器 - 支持热加载和校验"""
    
    DEFAULT_CONFIG = {
        "exchange": {
            "name": "binance",
            "api_key": "YOUR_BINANCE_API_KEY",
            "secret_key": "YOUR_BINANCE_SECRET_KEY",
            "testnet": True,
            "sandbox": True
        },
        "capital": {
            "initial_capital": 10000,
            "max_total_exposure": 0.8,
            "max_single_position": 0.1,
            "max_daily_loss": 0.05  # 新增：单日最大亏损 5%
        },
        "strategy": {
            "stop_loss": 0.019,
            "take_profit_1": 0.032,
            "take_profit_2": 0.065,
            "trailing_stop": 0.014,
            "tier2_factor": 0.55,
            "mom_threshold": 0.038,
            "max_hold_hours": 13,
            "base_risk": 0.0095,
            "fee": 0.0004,
            "vol_lookback": 28,
            "min_mom_score": 4.0,
            "min_mom_ret": 0.038
        },
        "trading_pairs": [
            "BTCUSDT", "ETHUSDT", "ADAUSDT", "SOLUSDT", "XRPUSDT",
            "DOTUSDT", "LINKUSDT", "BCHUSDT", "LTCUSDT", "UNIUSDT"
        ],
        "notifications": {
            "dingtalk_webhook": "",
            "telegram_bot_token": "",
            "telegram_chat_id": "",
            "alert_level": "INFO"  # INFO, WARNING, ERROR, CRITICAL
        },
        "system": {
            "log_max_bytes": 10485760,  # 10MB
            "log_backup_count": 5,
            "max_consecutive_errors": 10,
            "max_backoff_seconds": 1800,  # 30 分钟
            "state_file": "trading_state.json",
            "config_file": "config.json"
        }
    }
    
    def __init__(self, config_file: str = "config.json"):
        self.config_file = config_file
        self.config = None
        self._last_modified = 0
        self._lock = threading.Lock()
        
    def load(self) -> Dict:
        """加载配置，如果文件不存在则创建模板"""
        if not os.path.exists(self.config_file):
            self._create_template()
            raise FileNotFoundError(f"配置文件 {self.config_file} 已创建，请填写后重新运行")
            
        with open(self.config_file, 'r', encoding='utf-8') as f:
            config = json.load(f)
            
        # 合并默认配置（确保新字段存在）
        merged = self._deep_merge(self.DEFAULT_CONFIG, config)
        self._validate(merged)
        self.config = merged
        self._last_modified = os.path.getmtime(self.config_file)
        return merged
        
    def reload_if_changed(self) -> bool:
        """检查配置文件是否变化，是则重新加载"""
        try:
            current_mtime = os.path.getmtime(self.config_file)
            if current_mtime > self._last_modified:
                self.logger.info("🔄 检测到配置文件变化，正在热加载...")
                new_config = self.load()
                with self._lock:
                    self.config = new_config
                self.logger.info("✅ 配置热加载成功")
                return True
            return False
        except Exception as e:
            self.logger.error(f"配置热加载失败：{e}")
            return False
            
    def _create_template(self):
        """创建配置模板"""
        with open(self.config_file, 'w', encoding='utf-8') as f:
            json.dump(self.DEFAULT_CONFIG, f, indent=2, ensure_ascii=False)
        print(f"✅ 配置模板已创建：{self.config_file}")
        print("📝 请编辑配置文件填入 API 密钥和通知 webhook")
        
    def _deep_merge(self, base: Dict, override: Dict) -> Dict:
        """深度合并字典"""
        result = base.copy()
        for key, value in override.items():
            if key in result and isinstance(result[key], dict) and isinstance(value, dict):
                result[key] = self._deep_merge(result[key], value)
            else:
                result[key] = value
        return result
        
    def _validate(self, config: Dict):
        """校验配置合法性"""
        if config['exchange']['api_key'] == 'YOUR_BINANCE_API_KEY':
            raise ValueError("请先配置 API Key")
        if config['capital']['max_single_position'] > 0.5:
            raise ValueError("单仓位最大占比不能超过 50%")
        if config['system']['max_consecutive_errors'] < 1:
            raise ValueError("最大错误次数必须 >= 1")
            
    def set_logger(self, logger):
        self.logger = logger


# ==================== 通知管理器 ====================

class NotificationManager:
    """多通道通知管理器（钉钉 + Telegram）"""
    
    def __init__(self, config: Dict, executor: ThreadPoolExecutor):
        self.config = config
        self.executor = executor
        self.dingtalk_webhook = config.get('notifications', {}).get('dingtalk_webhook', '')
        self.telegram_token = config.get('notifications', {}).get('telegram_bot_token', '')
        self.telegram_chat_id = config.get('notifications', {}).get('telegram_chat_id', '')
        self.alert_level = config.get('notifications', {}).get('alert_level', 'INFO')
        
    async def send(self, title: str, content: str, level: str = "INFO"):
        """发送通知（异步）"""
        # 检查告警级别
        levels = ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
        if levels.index(level) < levels.index(self.alert_level):
            return
            
        tasks = []
        if self.dingtalk_webhook:
            tasks.append(self._send_dingtalk(title, content, level))
        if self.telegram_token and self.telegram_chat_id:
            tasks.append(self._send_telegram(title, content, level))
            
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
            
    async def _send_dingtalk(self, title: str, content: str, level: str):
        """发送钉钉通知"""
        try:
            color_map = {"INFO": "#008000", "WARNING": "#FFA500", "ERROR": "#FF0000", "CRITICAL": "#8B0000"}
            color = color_map.get(level, "#008000")
            
            payload = {
                "msgtype": "markdown",
                "markdown": {
                    "title": title,
                    "text": f"## <font color=\"{color}\">{title}</font>\n\n{content}\n\n时间：{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}"
                }
            }
            
            if AIOHTTP_AVAILABLE:
                async with aiohttp.ClientSession() as session:
                    async with session.post(
                        self.dingtalk_webhook,
                        json=payload,
                        timeout=aiohttp.ClientTimeout(total=10)
                    ) as response:
                        if response.status != 200:
                            text = await response.text()
                            logging.error(f"钉钉发送失败：{text}")
            else:
                import requests
                await asyncio.to_thread(
                    requests.post, self.dingtalk_webhook, json=payload, timeout=10
                )
        except Exception as e:
            logging.error(f"钉钉通知异常：{e}")
            
    async def _send_telegram(self, title: str, content: str, level: str):
        """发送 Telegram 通知"""
        try:
            text = f"*{title}*\n\n{content}\n\n_时间：{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}_"
            parse_mode = "Markdown"
            
            url = f"https://api.telegram.org/bot{self.telegram_token}/sendMessage"
            payload = {
                "chat_id": self.telegram_chat_id,
                "text": text,
                "parse_mode": parse_mode
            }
            
            if AIOHTTP_AVAILABLE:
                async with aiohttp.ClientSession() as session:
                    async with session.post(
                        url,
                        json=payload,
                        timeout=aiohttp.ClientTimeout(total=10)
                    ) as response:
                        if response.status != 200:
                            text = await response.text()
                            logging.error(f"Telegram 发送失败：{text}")
            else:
                import requests
                await asyncio.to_thread(
                    requests.post, url, json=payload, timeout=10
                )
        except Exception as e:
            logging.error(f"Telegram 通知异常：{e}")


# ==================== 熔断器 ====================

class CircuitBreaker:
    """异常熔断器"""
    
    def __init__(self, max_errors: int = 10, max_backoff: int = 1800):
        self.max_errors = max_errors
        self.max_backoff = max_backoff
        self.consecutive_errors = 0
        self.last_error_time = None
        self.is_open = False
        self._lock = threading.Lock()
        
    def record_success(self):
        """记录成功"""
        with self._lock:
            self.consecutive_errors = 0
            self.is_open = False
            
    def record_error(self) -> float:
        """记录错误，返回等待时间（秒）"""
        with self._lock:
            self.consecutive_errors += 1
            self.last_error_time = datetime.now()
            
            if self.consecutive_errors >= self.max_errors:
                self.is_open = True
                
            # 指数退避：30s * 2^(n-1)，上限 max_backoff
            wait_time = min(30 * (2 ** (self.consecutive_errors - 1)), self.max_backoff)
            return wait_time
            
    def can_proceed(self) -> bool:
        """检查是否可以继续交易"""
        return not self.is_open
        
    def get_status(self) -> Dict:
        """获取熔断器状态"""
        return {
            "is_open": self.is_open,
            "consecutive_errors": self.consecutive_errors,
            "max_errors": self.max_errors,
            "last_error": self.last_error_time.isoformat() if self.last_error_time else None
        }


# ==================== 原子化文件操作 ====================

@contextmanager
def file_lock(filepath: str):
    """文件锁上下文管理器"""
    lock_file = filepath + ".lock"
    with open(lock_file, 'w') as f:
        fcntl.flock(f.fileno(), fcntl.LOCK_EX)
        try:
            yield
        finally:
            fcntl.flock(f.fileno(), fcntl.LOCK_UN)


def atomic_write_json(filepath: str, data: Dict):
    """原子化写入 JSON（临时文件 + 重命名）"""
    dir_path = os.path.dirname(filepath) or '.'
    fd, temp_path = tempfile.mkstemp(suffix='.json', dir=dir_path)
    try:
        with os.fdopen(fd, 'w', encoding='utf-8') as f:
            json.dump(data, f, indent=2, ensure_ascii=False, default=str)
        shutil.move(temp_path, filepath)
    except Exception as e:
        if os.path.exists(temp_path):
            os.unlink(temp_path)
        raise e


# ==================== 交易引擎 ====================

class TradingEngine:
    """基于原回测策略的交易引擎 - 生产优化版"""
    
    def __init__(self, config_manager: ConfigManager):
        self.config_manager = config_manager
        self.config = config_manager.config
        
        # 初始化交易所（异步版本）
        exchange_class = getattr(ccxt_async, self.config['exchange']['name'])
        self.exchange = exchange_class({
            'apiKey': self.config['exchange']['api_key'],
            'secret': self.config['exchange']['secret_key'],
            'sandbox': self.config['exchange'].get('testnet', True),
            'enableRateLimit': True,
            'timeout': 30000,
            'options': {
                'adjustForTimeDifference': True,
                'defaultType': 'spot'
            }
        })
        
        # 策略参数（从配置读取）
        strategy = self.config['strategy']
        self.STOP_LOSS = strategy['stop_loss']
        self.TAKE_PROFIT_1 = strategy['take_profit_1']
        self.TAKE_PROFIT_2 = strategy['take_profit_2']
        self.TRAILING_STOP = strategy['trailing_stop']
        self.TIER2_FACTOR = strategy['tier2_factor']
        self.MOM_THRESHOLD = strategy['mom_threshold']
        self.MAX_HOLD = strategy['max_hold_hours']
        self.BASE_RISK = strategy['base_risk']
        self.FEE = strategy['fee']
        self.VOL_LOOKBACK = strategy['vol_lookback']
        self.MIN_MOM_SCORE = strategy['min_mom_score']
        self.MIN_MOM_RET = strategy['min_mom_ret']
        
        # 资金管理
        self.initial_capital = self.config['capital']['initial_capital']
        self.current_capital = self.initial_capital
        self.max_total_exposure = self.config['capital']['max_total_exposure']
        self.max_single_position = self.config['capital']['max_single_position']
        self.max_daily_loss = self.config['capital']['max_daily_loss']
        self.daily_start_capital = self.initial_capital
        self.last_reset_date = datetime.now().date()
        
        # 持仓管理
        self.position = None
        self.trades_history = []
        self.consecutive_losses = 0
        
        # 系统组件
        self.circuit_breaker = CircuitBreaker(
            max_errors=self.config['system']['max_consecutive_errors'],
            max_backoff=self.config['system']['max_backoff_seconds']
        )
        self.executor = ThreadPoolExecutor(max_workers=4, thread_name_prefix="trading_worker")
        
        # 通知管理器
        self.notification_manager = NotificationManager(self.config, self.executor)
        
        # 状态文件
        self.state_file = self.config['system']['state_file']
        
        # 精度缓存
        self.market_precision = {}
        
        # 初始化日志
        self._setup_logging()
        
        # 加载持久化状态
        self.load_state()
        
        self.logger.info("✅ 交易引擎初始化完成")
        
    def _setup_logging(self):
        """设置日志轮转"""
        from logging.handlers import RotatingFileHandler
        
        log_file = 'trading.log'
        max_bytes = self.config['system']['log_max_bytes']
        backup_count = self.config['system']['log_backup_count']
        
        # 清除现有 handler
        root_logger = logging.getLogger()
        root_logger.handlers = []
        
        # 旋转文件 handler
        file_handler = RotatingFileHandler(
            log_file,
            maxBytes=max_bytes,
            backupCount=backup_count,
            encoding='utf-8'
        )
        file_handler.setFormatter(logging.Formatter(
            '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
        ))
        
        # 控制台 handler
        console_handler = logging.StreamHandler()
        console_handler.setFormatter(logging.Formatter(
            '%(asctime)s - %(levelname)s - %(message)s'
        ))
        
        # 配置根日志
        logging.basicConfig(
            level=logging.INFO,
            handlers=[file_handler, console_handler]
        )
        
        self.logger = logging.getLogger("TradingEngine")
        self.config_manager.set_logger(self.logger)
        
        self.logger.info(f"📝 日志已配置：{log_file} (max={max_bytes/1024/1024:.1f}MB, backup={backup_count})")
        
    async def initialize(self):
        """异步初始化"""
        try:
            # 加载市场精度
            markets = await self.exchange.load_markets()
            for symbol in self.config['trading_pairs']:
                if symbol in markets:
                    market = markets[symbol]
                    self.market_precision[symbol] = {
                        'amount': market.get('precision', {}).get('amount', 8),
                        'price': market.get('precision', {}).get('price', 8),
                        'min_amount': market.get('limits', {}).get('amount', {}).get('min', 0),
                        'min_cost': market.get('limits', {}).get('cost', {}).get('min', 10)
                    }
            self.logger.info(f"✅ 已加载 {len(self.market_precision)} 个交易对精度信息")
            
            # 检查连接
            ticker = await self.exchange.fetch_ticker('BTCUSDT')
            self.logger.info(f"✅ 交易所连接正常，BTC 价格：{ticker['last']}")
            
        except Exception as e:
            self.logger.error(f"初始化失败：{e}")
            raise
            
    def load_state(self):
        """加载持久化状态"""
        try:
            if os.path.exists(self.state_file):
                with file_lock(self.state_file):
                    with open(self.state_file, 'r', encoding='utf-8') as f:
                        state = json.load(f)
                        
                self.trades_history = state.get('trades_history', [])
                self.consecutive_losses = state.get('consecutive_losses', 0)
                
                # 恢复持仓
                pos = state.get('current_position')
                if pos:
                    if isinstance(pos.get('entry_time'), str):
                        pos['entry_time'] = datetime.fromisoformat(pos['entry_time'])
                    self.position = pos
                    self.logger.info(f"📊 恢复持仓：{pos['symbol']} x {pos['size']} @ {pos['entry_price']}")
                    
                self.logger.info(f"📚 加载历史：{len(self.trades_history)} 笔交易，连亏：{self.consecutive_losses}")
        except Exception as e:
            self.logger.error(f"加载状态失败：{e}")
            
    def save_state(self):
        """原子化保存状态"""
        try:
            state = {
                'trades_history': self.trades_history[-1000:],  # 只保留最近 1000 条
                'consecutive_losses': self.consecutive_losses,
                'current_position': self.position,
                'last_update': datetime.now().isoformat(),
                'daily_start_capital': self.daily_start_capital,
                'last_reset_date': self.last_reset_date.isoformat()
            }
            with file_lock(self.state_file):
                atomic_write_json(self.state_file, state)
        except Exception as e:
            self.logger.error(f"保存状态失败：{e}")
            
    def _reset_daily_stats(self):
        """重置每日统计"""
        today = datetime.now().date()
        if today > self.last_reset_date:
            self.daily_start_capital = self.current_capital
            self.last_reset_date = today
            self.logger.info("📅 已重置每日统计")
            
    def _check_daily_loss_limit(self) -> bool:
        """检查单日亏损限制"""
        daily_pnl = self.current_capital - self.daily_start_capital
        daily_pnl_pct = daily_pnl / self.daily_start_capital
        
        if daily_pnl_pct < -self.max_daily_loss:
            self.logger.error(f"🚨 触发单日亏损限制！今日亏损：{daily_pnl_pct*100:.2f}%")
            return False
        return True
        
    def format_quantity(self, symbol: str, quantity: float, price: float) -> float:
        """格式化数量（使用 Decimal 保证精度）"""
        if symbol not in self.market_precision:
            self.logger.warning(f"未知交易对精度：{symbol}")
            return max(0, quantity)
            
        prec = self.market_precision[symbol]
        
        # 使用 Decimal 精确计算
        qty_decimal = Decimal(str(quantity))
        price_decimal = Decimal(str(price))
        
        # 向下取整到精度
        if isinstance(prec['amount'], (int, float)):
            step = Decimal(10) ** (-int(prec['amount']))
            qty_decimal = (qty_decimal / step).to_integral_value(rounding=ROUND_DOWN) * step
        else:
            qty_decimal = qty_decimal.quantize(Decimal('0.00000001'), rounding=ROUND_DOWN)
            
        quantity = float(qty_decimal)
        
        # 检查最小交易量
        if quantity < prec['min_amount']:
            self.logger.debug(f"数量小于最小限制：{quantity} < {prec['min_amount']}")
            return 0
            
        # 检查最小订单价值
        order_value = quantity * price
        if order_value < prec['min_cost']:
            self.logger.debug(f"订单价值小于最小限制：{order_value:.2f} < {prec['min_cost']}")
            return 0
            
        return max(0, quantity)
        
    async def get_market_data(self, symbols: List[str]) -> Dict[str, pd.DataFrame]:
        """获取市场数据（使用交易所服务器时间）"""
        data = {}
        try:
            # 获取服务器时间
            server_time = await self.exchange.fetch_time()
            current_hour_ts = int(datetime.utcfromtimestamp(server_time / 1000)
                                  .replace(minute=0, second=0, microsecond=0).timestamp() * 1000)
                                  
            for symbol in symbols:
                try:
                    ohlcv = await self.exchange.fetch_ohlcv(symbol, timeframe='1h', limit=60)
                    df = pd.DataFrame(ohlcv, columns=['timestamp', 'open', 'high', 'low', 'close', 'volume'])
                    df['datetime'] = pd.to_datetime(df['timestamp'], unit='ms')
                    data[symbol] = df
                except Exception as e:
                    self.logger.error(f"获取 {symbol} 数据失败：{e}")
                    
        except Exception as e:
            self.logger.error(f"获取市场数据失败：{e}")
            
        return data, current_hour_ts
        
    def _get_closed_bar_index(self, df: pd.DataFrame, current_hour_ts: int) -> int:
        """获取已收盘 K 线索引"""
        last_bar_ts = df['timestamp'].iloc[-1]
        # 如果最新 K 线开盘时间 == 当前整点 → 正在形成 → 用 -2
        # 否则 → 已收盘 → 用 -1
        return -2 if last_bar_ts == current_hour_ts else -1
        
    def calculate_signals(self, market_data: Dict, current_hour_ts: int) -> Optional[Dict]:
        """计算交易信号"""
        btc_data = market_data.get('BTCUSDT')
        eth_data = market_data.get('ETHUSDT')
        
        if btc_data is None or eth_data is None or len(btc_data) < 40:
            return None
            
        use_idx = self._get_closed_bar_index(btc_data, current_hour_ts)
        
        # 动量计算
        btc5 = btc_data['close'].iloc[use_idx] / btc_data['close'].iloc[use_idx-4] - 1
        eth5 = eth_data['close'].iloc[use_idx] / eth_data['close'].iloc[use_idx-4] - 1
        btc1 = btc_data['close'].iloc[use_idx] / btc_data['close'].iloc[use_idx-1] - 1
        eth1 = eth_data['close'].iloc[use_idx] / eth_data['close'].iloc[use_idx-1] - 1
        
        if pd.isna(btc5) or pd.isna(eth5):
            return None
            
        # 波动率过滤
        vol_start = use_idx - self.VOL_LOOKBACK + 1
        btc_vol = btc_data['close'].iloc[vol_start:use_idx+1].pct_change().std()
        if pd.isna(btc_vol) or btc_vol > 0.027:
            return None
            
        # 趋势确认
        btc3 = btc_data['close'].iloc[use_idx] / btc_data['close'].iloc[use_idx-3] - 1
        eth3 = eth_data['close'].iloc[use_idx] / eth_data['close'].iloc[use_idx-3] - 1
        if btc3 <= 0 or eth3 <= 0:
            return None
            
        # 风险调整
        risk = self.BASE_RISK * (0.75 if self.consecutive_losses >= 2 else 1.0)
        
        # 检查出场
        if self.position:
            return self._check_exit(market_data, current_hour_ts, risk)
            
        # 检查入场
        if btc5 > self.MOM_THRESHOLD and eth5 > self.MOM_THRESHOLD and btc1 > 0 and eth1 > 0:
            return self._find_best_entry(market_data, current_hour_ts, risk)
            
        return None
        
    def _check_exit(self, market_data: Dict, current_hour_ts: int, risk: float) -> Optional[Dict]:
        """检查出场条件"""
        symbol = self.position['symbol']
        data = market_data.get(symbol)
        
        if data is None or len(data) < 7:
            return None
            
        use_idx = self._get_closed_bar_index(data, current_hour_ts)
        prev_close = data['close'].iloc[use_idx]
        
        if pd.isna(prev_close) or prev_close <= 0:
            return None
            
        pnl = prev_close / self.position['entry_price'] - 1
        
        # 持仓时间
        entry_time = self.position.get('entry_time', datetime.now())
        hold_hours = int((datetime.now() - entry_time).total_seconds() / 3600)
        
        # 更新最高价
        if prev_close > self.position['high']:
            self.position['high'] = prev_close
            
        # 出场逻辑
        exit_now = False
        reason = ''
        
        if self.position.get('tier2', False):
            if pnl < -self.STOP_LOSS * self.TIER2_FACTOR:
                exit_now, reason = True, 'SL2'
            elif prev_close < self.position['high'] * (1 - self.TRAILING_STOP * self.TIER2_FACTOR):
                exit_now, reason = True, 'TS2'
            elif pnl > self.TAKE_PROFIT_2:
                exit_now, reason = True, 'TP2'
        else:
            if pnl < -self.STOP_LOSS:
                exit_now, reason = True, 'SL'
            elif pnl > self.TAKE_PROFIT_1:
                self.position['tier2'] = True
            elif prev_close < self.position['high'] * (1 - self.TRAILING_STOP):
                exit_now, reason = True, 'TS'
                
        if hold_hours >= self.MAX_HOLD:
            exit_now, reason = True, 'TIME'
            
        if exit_now:
            return {
                'action': 'SELL',
                'symbol': symbol,
                'size': self.position['size'],
                'reason': reason,
                'hold_hours': hold_hours
            }
            
        return None
        
    def _find_best_entry(self, market_data: Dict, current_hour_ts: int, risk: float) -> Optional[Dict]:
        """寻找最佳入场标的"""
        candidates = []
        trading_pairs = [p for p in self.config['trading_pairs'] if p not in ['BTCUSDT', 'ETHUSDT']]
        
        for symbol in trading_pairs:
            data = market_data.get(symbol)
            if data is None or len(data) < 12:
                continue
                
            use_idx = self._get_closed_bar_index(data, current_hour_ts)
            
            r5 = data['close'].iloc[use_idx] / data['close'].iloc[use_idx-4] - 1
            r3 = data['close'].iloc[use_idx] / data['close'].iloc[use_idx-3] - 1
            r1 = data['close'].iloc[use_idx] / data['close'].iloc[use_idx-1] - 1
            
            if pd.isna(r5) or pd.isna(r3) or pd.isna(r1):
                continue
            if r5 <= self.MIN_MOM_RET or r3 <= 0:
                continue
                
            # 波动率
            vol_start = use_idx - self.VOL_LOOKBACK + 1
            vol = data['close'].iloc[vol_start:use_idx+1].pct_change().std()
            if pd.isna(vol) or vol == 0 or vol > 0.052:
                continue
                
            # 动量质量
            mom_quality = (r5 > r3 > r1 * 0.85) or (r5 > 0.055 and r3 > 0.035)
            
            # 综合得分
            score = (r5 * 0.52 + r3 * 0.33 + r1 * 0.15) / vol
            if mom_quality:
                score *= 1.25
            if score < self.MIN_MOM_SCORE:
                continue
                
            # 入场价
            if use_idx == -2:
                entry_price = data['open'].iloc[-1]
            else:
                # 实时价格
                ticker = None
                try:
                    ticker = await self.exchange.fetch_ticker(symbol)
                    entry_price = ticker.get('last', data['close'].iloc[-1])
                except:
                    entry_price = data['close'].iloc[-1]
                    
            if pd.isna(entry_price) or entry_price <= 0:
                continue
                
            candidates.append({
                'symbol': symbol,
                'score': score,
                'entry_price': float(entry_price),
                'vol': float(vol),
                'r5': float(r5)
            })
            
        if not candidates:
            return None
            
        # 选择最佳
        candidates.sort(key=lambda x: x['score'], reverse=True)
        best = candidates[0]
        
        # 仓位计算
        vol_adj = min(1.0, 0.018 / best['vol'])
        position_size = self.current_capital * risk / self.STOP_LOSS * vol_adj
        position_size_usd = min(position_size, self.current_capital * self.max_single_position)
        
        quantity = self.format_quantity(best['symbol'], position_size_usd / best['entry_price'], best['entry_price'])
        
        if quantity <= 0:
            return None
            
        return {
            'action': 'BUY',
            'symbol': best['symbol'],
            'quantity': quantity,
            'entry_price': best['entry_price'],
            'score': best['score']
        }
        
    async def execute_order(self, symbol: str, side: str, amount: float, retry: int = 3) -> Optional[Dict]:
        """执行订单（带重试）"""
        for attempt in range(retry):
            try:
                if amount <= 0:
                    self.logger.error(f"无效数量：{amount}")
                    return None
                    
                # 刷新余额
                balance = await self.exchange.fetch_balance()
                usdt_free = balance.get('USDT', {}).get('free', 0)
                
                if side.upper() == 'BUY':
                    ticker = await self.exchange.fetch_ticker(symbol)
                    required = amount * ticker['last']
                    if required > usdt_free * 0.95:
                        self.logger.warning(f"资金不足：需要 {required:.2f}, 可用 {usdt_free:.2f}")
                        return None
                    order = await self.exchange.create_market_buy_order(symbol, amount)
                else:
                    order = await self.exchange.create_market_sell_order(symbol, amount)
                    
                # 等待成交确认
                await asyncio.sleep(0.5)
                order = await self.exchange.fetch_order(order['id'], symbol)
                
                status = order.get('status', '')
                filled = float(order.get('filled', 0) or 0)
                
                if filled <= 0:
                    self.logger.warning(f"订单未成交，尝试 {attempt+1}/{retry}")
                    await asyncio.sleep(1)
                    continue
                    
                avg_price = float(order.get('average', 0) or order.get('cost', 0) / filled)
                fee = order.get('fee', {})
                fee_cost = float(fee.get('cost', 0) or 0) if fee else 0
                
                self.logger.info(f"✅ 订单成交：{side} {filled:.6f} {symbol} @ {avg_price:.4f}, 手续费：{fee_cost:.4f}")
                
                return {
                    'order': order,
                    'average_price': avg_price,
                    'filled': filled,
                    'cost': float(order.get('cost', 0)),
                    'fee': fee_cost,
                    'side': side.upper()
                }
                
            except Exception as e:
                self.logger.error(f"订单执行失败 (尝试 {attempt+1}/{retry}): {e}")
                if attempt < retry - 1:
                    await asyncio.sleep(2 ** attempt)  # 指数退避
                else:
                    return None
                    
        return None
        
    def update_position(self, symbol: str, side: str, quantity: float, price: float, 
                       order_result: Dict = None, reason: str = None, hold_hours: int = None):
        """更新持仓"""
        if side.upper() == 'BUY':
            actual_qty = order_result['filled'] if order_result else quantity
            actual_price = order_result['average_price'] if order_result else price
            actual_cost = order_result['cost'] if order_result else quantity * price
            fee = order_result['fee'] if order_result else 0
            
            self.position = {
                'symbol': symbol,
                'size': actual_qty,
                'entry_price': actual_price,
                'entry_time': datetime.now(),
                'high': actual_price,
                'tier2': False
            }
            
            self.logger.info(f"📈 开仓：{symbol} x {actual_qty:.6f} @ {actual_price:.4f}, 花费：{actual_cost:.2f} USDT")
            self.save_state()
            
        elif side.upper() == 'SELL' and self.position:
            orig_price = self.position['entry_price']
            orig_size = self.position['size']
            
            actual_qty = order_result['filled'] if order_result else quantity
            actual_price = order_result['average_price'] if order_result else price
            actual_proceeds = order_result['cost'] if order_result else quantity * price
            fee = order_result['fee'] if order_result else 0
            
            pnl = (actual_price / orig_price - 1) * (orig_size * orig_price)
            
            trade_record = {
                'symbol': symbol,
                'action': 'SELL',
                'size': actual_qty,
                'entry_price': orig_price,
                'exit_price': actual_price,
                'pnl': pnl,
                'fee': fee,
                'reason': reason,
                'hold_hours': hold_hours,
                'timestamp': datetime.now().isoformat()
            }
            self.trades_history.append(trade_record)
            
            self.logger.info(f"📉 平仓：{symbol} x {actual_qty:.6f} @ {actual_price:.4f}, 盈亏：{pnl:.2f} USDT ({pnl/orig_size/orig_price*100:.2f}%)")
            
            # 更新连亏
            if pnl < 0:
                self.consecutive_losses += 1
            else:
                self.consecutive_losses = 0
                
            self.position = None
            self.save_state()
            
    async def reconcile_with_exchange(self):
        """与交易所对账"""
        try:
            balance = await self.exchange.fetch_balance()
            usdt_total = balance.get('USDT', {}).get('total', 0)
            self.current_capital = usdt_total
            
            # 检查持仓一致性
            if self.position:
                base_coin = self.position['symbol'].replace('USDT', '')
                exchange_amount = balance.get(base_coin, {}).get('total', 0)
                
                diff_pct = abs(exchange_amount - self.position['size']) / max(self.position['size'], 1e-8)
                
                if exchange_amount <= 0 and self.position['size'] > 0:
                    self.logger.error(f"🚨 对账失败！本地有持仓但交易所为空，强制清空")
                    self.position = None
                    self.save_state()
                elif diff_pct > 0.01:  # 差异超过 1%
                    self.logger.warning(f"⚠️ 持仓差异 {diff_pct*100:.2f}%，以交易所为准修正")
                    self.position['size'] = exchange_amount
                    self.save_state()
                    
        except Exception as e:
            self.logger.error(f"对账失败：{e}")
            
    async def run_cycle(self):
        """执行交易循环"""
        try:
            # 检查熔断器
            if not self.circuit_breaker.can_proceed():
                self.logger.warning("🚨 熔断器触发，暂停交易")
                return False
                
            # 热加载配置
            self.config_manager.reload_if_changed()
            
            # 重置每日统计
            self._reset_daily_stats()
            
            # 检查单日亏损
            if not self._check_daily_loss_limit():
                await self.notification_manager.send(
                    "🚨 单日亏损限制触发",
                    f"今日亏损超过 {self.max_daily_loss*100:.1f}%，停止交易",
                    "CRITICAL"
                )
                return False
                
            # 对账
            await self.reconcile_with_exchange()
            
            # 获取数据
            market_data, current_hour_ts = await self.get_market_data(self.config['trading_pairs'])
            
            if not market_data:
                raise Exception("无法获取市场数据")
                
            # 计算信号
            signal = self.calculate_signals(market_data, current_hour_ts)
            
            if signal:
                action = signal['action']
                
                if action == 'BUY':
                    self.logger.info(f"🎯 买入信号：{signal['symbol']} (得分：{signal['score']:.2f})")
                    
                    order_result = await self.execute_order(
                        signal['symbol'], 'BUY', signal['quantity']
                    )
                    
                    if order_result:
                        self.update_position(
                            signal['symbol'], 'BUY', signal['quantity'],
                            signal['entry_price'], order_result
                        )
                        
                        await self.notification_manager.send(
                            f"【买入】{signal['symbol']}",
                            f"买入 {order_result['filled']:.6f} @ {order_result['average_price']:.4f}\n"
                            f"策略得分：{signal['score']:.2f}",
                            "INFO"
                        )
                        
                elif action == 'SELL':
                    self.logger.info(f"🎯 卖出信号：{signal['symbol']} ({signal['reason']}, 持有：{signal['hold_hours']}h)")
                    
                    order_result = await self.execute_order(
                        signal['symbol'], 'SELL', signal['size']
                    )
                    
                    if order_result:
                        pnl_pct = (order_result['average_price'] / self.position['entry_price'] - 1) * 100 if self.position else 0
                        
                        self.update_position(
                            signal['symbol'], 'SELL', signal['size'],
                            signal.get('entry_price', 0), order_result,
                            signal['reason'], signal['hold_hours']
                        )
                        
                        await self.notification_manager.send(
                            f"【卖出】{signal['symbol']}",
                            f"卖出 {order_result['filled']:.6f}\n"
                            f"原因：{signal['reason']}\n"
                            f"持有：{signal['hold_hours']}小时\n"
                            f"盈亏：{pnl_pct:.2f}%",
                            "INFO"
                        )
                        
            # 显示状态
            if self.position:
                ticker = await self.exchange.fetch_ticker(self.position['symbol'])
                current_price = ticker['last']
                pnl_pct = (current_price - self.position['entry_price']) / self.position['entry_price'] * 100
                hold_hours = int((datetime.now() - self.position['entry_time']).total_seconds() / 3600)
                self.logger.info(f"📊 持仓：{self.position['symbol']} x {self.position['size']} @ {self.position['entry_price']}, "
                                f"当前：{current_price}, 盈亏：{pnl_pct:.2f}%, 持有：{hold_hours}h")
            else:
                self.logger.info("💤 无持仓")
                
            # 记录成功
            self.circuit_breaker.record_success()
            return True
            
        except KeyboardInterrupt:
            self.logger.info("⛔ 收到停止信号")
            return False
        except Exception as e:
            self.logger.error(f"❌ 循环异常：{e}")
            wait_time = self.circuit_breaker.record_error()
            self.logger.info(f"⏳ 等待 {wait_time:.0f} 秒后重试（错误计数：{self.circuit_breaker.consecutive_errors}）")
            
            await self.notification_manager.send(
                "⚠️ 交易异常",
                f"错误：{str(e)}\n"
                f"连续错误：{self.circuit_breaker.consecutive_errors}\n"
                f"等待时间：{wait_time:.0f}秒",
                "ERROR"
            )
            
            await asyncio.sleep(wait_time)
            return True  # 继续运行
            
    async def close_all_positions(self):
        """平掉所有持仓"""
        self.logger.info("🔄 正在平仓...")
        
        try:
            if self.position:
                symbol = self.position['symbol']
                balance = await self.exchange.fetch_balance()
                base_coin = symbol.replace('USDT', '')
                amount = balance.get(base_coin, {}).get('free', 0)
                
                if amount > 0:
                    order_result = await self.execute_order(symbol, 'SELL', amount)
                    if order_result:
                        self.update_position(symbol, 'SELL', amount, 0, order_result, 'MANUAL_CLOSE', 0)
                        
            await self.notification_manager.send(
                "【全部平仓】",
                "所有持仓已平仓，交易结束",
                "WARNING"
            )
            
        except Exception as e:
            self.logger.error(f"平仓失败：{e}")
            
    async def start_trading(self):
        """开始交易"""
        self.logger.info("🚀 启动交易系统...")
        
        await self.notification_manager.send(
            "【系统启动】",
            f"交易系统已启动\n"
            f"交易对：{len(self.config['trading_pairs'])} 个\n"
            f"初始资金：{self.initial_capital} USDT\n"
            f"熔断阈值：{self.config['system']['max_consecutive_errors']} 次错误",
            "INFO"
        )
        
        while True:
            try:
                # 等待下一个整点
                now = datetime.now()
                next_hour = (now + timedelta(hours=1)).replace(minute=0, second=0, microsecond=0)
                wait_seconds = (next_hour - now).total_seconds()
                
                self.logger.info(f"⏰ 等待 {wait_seconds:.0f} 秒至下个整点...")
                await asyncio.sleep(wait_seconds)
                
                # 执行循环
                should_continue = await self.run_cycle()
                
                if not should_continue:
                    break
                    
            except KeyboardInterrupt:
                self.logger.info("⛔ 手动停止")
                await self.close_all_positions()
                break
            except Exception as e:
                self.logger.error(f"主循环异常：{e}")
                await asyncio.sleep(60)
                
    async def shutdown(self):
        """关闭资源"""
        self.logger.info("🔒 关闭交易引擎...")
        await self.exchange.close()
        self.executor.shutdown(wait=False)
        self.logger.info("✅ 已安全关闭")


# ==================== 主函数 ====================

async def main():
    """主入口"""
    print("="*60)
    print("🎯 基于原回测策略的实盘交易系统 - 生产优化版")
    print("="*60)
    
    config_manager = ConfigManager()
    
    try:
        config = config_manager.load()
    except FileNotFoundError as e:
        print(e)
        return
    except ValueError as e:
        print(f"❌ 配置校验失败：{e}")
        return
        
    engine = TradingEngine(config_manager)
    
    try:
        await engine.initialize()
        await engine.start_trading()
    except KeyboardInterrupt:
        pass
    except Exception as e:
        print(f"❌ 系统异常：{e}")
    finally:
        await engine.shutdown()


if __name__ == "__main__":
    asyncio.run(main())
