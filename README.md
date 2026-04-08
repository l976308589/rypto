# 🚀 基于原回测策略的实盘交易系统

生产级加密货币量化交易系统，与历史回测策略完全一致，确保策略逻辑、参数和风控完全相同。

## ✨ 核心特性

### 🛡️ 高可靠性
- **原子化状态持久化**：文件锁 + 临时文件写入，零损坏风险
- **异常熔断机制**：连续错误触发指数退避（30s→30min），防止雪崩
- **订单重试机制**：网络波动自动重试 3 次，不丢单
- **交易所时间同步**：使用服务器时间判断 K 线，杜绝未来函数

### 💰 资金安全
- **实时对账**：每次循环检查本地持仓与交易所实际余额
- **单日风控**：日亏损超 5% 自动停止交易
- **精度处理**：使用 Decimal 精确计算，消除浮点误差
- **最小订单检查**：自动格式化数量和金额，符合交易所要求

### 🔧 运维友好
- **日志轮转**：10MB×5 备份，防止日志爆满
- **配置热加载**：修改 config.json 自动生效，无需重启
- **多通道通知**：钉钉 + Telegram 双通道，分级告警
- **异步架构**：全异步 IO，高效稳定

## 📋 策略参数

| 参数 | 值 | 说明 |
|------|-----|------|
| STOP_LOSS | 1.9% | 止损线 |
| TAKE_PROFIT_1 | 3.2% | 第一止盈位 |
| TAKE_PROFIT_2 | 6.5% | 第二止盈位 |
| TRAILING_STOP | 1.4% | 追踪止损 |
| MAX_HOLD | 13 小时 | 最大持仓时间 |
| BASE_RISK | 0.95% | 基础风险敞口 |
| MIN_MOM_SCORE | 4.0 | 最小动量得分 |

## 🚀 快速开始

### 1. 环境准备

```bash
# 克隆仓库
git clone <your-repo-url>
cd trading-system

# 安装依赖
pip install -r requirements.txt
```

### 2. 配置账户

编辑 `config.json`：

```json
{
  "exchange": {
    "name": "binance",
    "api_key": "YOUR_API_KEY",
    "secret_key": "YOUR_SECRET_KEY",
    "testnet": true
  },
  "capital": {
    "initial_capital": 10000,
    "max_total_exposure": 0.8,
    "max_single_position": 0.1
  },
  "trading_pairs": [
    "BTCUSDT", "ETHUSDT", "ADAUSDT", "SOLUSDT", "XRPUSDT"
  ],
  "notifications": {
    "dingtalk_webhook": "https://oapi.dingtalk.com/robot/send?access_token=xxx",
    "telegram_bot_token": "YOUR_BOT_TOKEN",
    "telegram_chat_id": "YOUR_CHAT_ID"
  }
}
```

### 3. 运行系统

```bash
# 测试网运行（推荐先测试）
python trading_engine.py

# 实盘运行（修改 config.json 中 testnet: false）
python trading_engine.py
```

## 📁 项目结构

```
trading-system/
├── trading_engine.py      # 主交易引擎
├── config.json           # 配置文件（需手动编辑）
├── requirements.txt      # Python 依赖
├── .gitignore           # Git 忽略规则
├── README.md            # 本文件
├── trading_state.json   # 交易状态（自动生成，勿改）
└── trading.log          # 日志文件（自动轮转）
```

## 🔔 通知系统

### 钉钉机器人配置
1. 创建钉钉群机器人
2. 获取 Webhook URL
3. 填入 `config.json` 的 `dingtalk_webhook`

### Telegram Bot 配置
1. 联系 @BotFather 创建机器人
2. 获取 Token
3. 联系 @userinfobot 获取 Chat ID
4. 填入 `config.json` 的 `telegram_bot_token` 和 `telegram_chat_id`

## ⚠️ 风险提示

1. **先测试网验证**：建议先在测试网运行 1-2 周
2. **资金限制**：实盘初始资金建议≤总资金的 10%
3. **定期备份**：`trading_state.json` 重要数据定期备份
4. **监控告警**：配置通知渠道，及时接收异常报警
5. **API 权限**：仅开启现货交易权限，禁止提现权限

## 📊 监控指标

系统会自动记录以下指标到日志：
- 交易信号（买入/卖出）
- 持仓盈亏
- 连续亏损次数
- 资金使用情况
- 异常事件和熔断状态

## 🤝 贡献指南

欢迎提交 Issue 和 Pull Request！

## 📄 许可证

MIT License

## 📞 支持

如有问题请提交 Issue 或联系开发者。

---

**免责声明**：本代码仅供学习研究使用，不构成投资建议。加密货币交易风险极高，使用本系统造成的任何损失由用户自行承担。
