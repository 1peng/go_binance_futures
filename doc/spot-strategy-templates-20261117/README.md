# 现货策略模板（2026-11-17 行情版）

> 生成时间：2026-11-17 21:10（UTC+8）
> 数据来源：Binance **现货** `api.binance.com` 实时 K 线（BTC/ETH/BNB × 1d/4h/1h，各 200 根）
> 校验方式：走系统真实校验链 `spotquant.ParseTemplateFields` → `ValidateTechnology` → `ParseRules` → `expr.Compile/expr.Run`，5 个模板全部 PASS
> 导入结果：`POST /spot-quant/strategy-templates/import` 全部 `created`，库内 id 1–5（未绑定任何币种）

## 一、当前现货行情快照

| 指标 | BTCUSDT | ETHUSDT | BNBUSDT |
|---|---|---|---|
| 最新价 | 65,160 | 1,826.6 | 594.6 |
| 1d RSI14 | **24.8** | **26.2** | **27.0** |
| 1d EMA20 / EMA50 | 72,378 / 76,242 | 2,072 / 2,244 | 660 / 695 |
| 1d ADX14（+DI/−DI） | 37.2（7.0/37.5） | 32.9（9.3/34.3） | 42.3（6.4/37.3） |
| 1d KC50(2.75σ) 位置 | **−2.46σ** | **−2.12σ** | **−2.45σ** |
| 4h RSI14 | 39.0 | 40.0 | 38.3 |
| 4h ADX14（+DI/−DI） | 52.4（10.3/24.5） | 46.6（10.9/24.4） | 45.1（10.7/21.9） |
| 1h RSI14 | 55.3 | 51.9 | 54.3 |
| 1h ADX14 | **9.8** | 15.5 | **9.8** |
| 1h ATR14（占价格比） | 412（0.63%） | 16.0（0.88%） | 3.28（0.55%） |
| 1h BOLL20 位置 | +0.98σ | +0.34σ | +1.12σ |
| 1h 近 20 根区间 | 64,080 – 65,535 | 1,786 – 1,843 | 587 – 595 |

**判断**：日线级别是明确空头（ADX 33–42，−DI 大幅占优，价格跌破 1d 肯特纳下轨、低于 EMA20/50 达 10% 以上），日线 RSI 处于 24–27 的深度超卖；但 1h 已收敛止跌（ADX 仅 10–15，价格站回 BOLL 中轨上方 0.3–1.1σ）。现货**只能做多**，因此模板全部是"超跌后的多头右侧进场 + 严格止盈止损"，不设计做空。

## 二、模板清单（现货专用，只做多）

| 文件 | 模板名（库内 id） | 适用行情 | 周期结构 |
|---|---|---|---|
| `01-spot-oversold-reclaim-long-1h.json` | 现货·深度超卖回归做多（id 1） | **当前主场景**：日线深度超卖 + 1h 首次收复 EMA20 | 1d/4h RSI 定背景 / 1h KC2.75σ + EMA20 触发 / 1h ATR 止损 |
| `02-spot-boll-range-reversion-1h.json` | 现货·布林带下轨均值回归（id 2） | 1h 横盘震荡（ADX<20），区间低吸 | 1h BOLL144(2σ/2.5σ) |
| `03-spot-4h-pullback-long.json` | 现货·4h 多头回踩 EMA20（id 3） | 趋势由空转多后的顺势上车 | 4h EMA20/50 + 1h EMA20 确认 |
| `04-spot-donchian-breakout-long-1h.json` | 现货·唐奇安突破追踪（id 4） | 1h 区间被有效打破、行情从震荡转趋势 | 1h DC24 / 4h DC55 / 1h Supertrend |
| `05-spot-supertrend-flip-long-4h.json` | 现货·4h Supertrend 翻多跟随（id 5） | 4h 级别趋势反转确认 | 4h Supertrend10×3 + 1h EMA20/50 |

### 各模板逻辑要点

**01 深度超卖回归做多**（与当前行情最贴合）
- 开仓：`1d RSI < 35` 或 `4h RSI < 32`；近 12 根 1h 内曾跌破 KC(2.75σ) 下轨；1h 收盘首次收复 EMA20（上一根还在其下方）；1h RSI 40–68；1h 成交额环比放大；启动满 10 分钟。
- 平仓：跌破成本 1.5×1h ATR、现货 ROI ≤ −6%、1h 收盘站上 KC 中轨（修复完成）、ROI ≥ 8% 且 1h 转阴。

**02 布林带下轨均值回归**
- 开仓：1h ADX < 20；BOLL144 带宽 1.5%–8%；上一根刺破 2σ 下轨、当前收回轨内；1h RSI 28–50（不接飞刀）；启动满 10 分钟。
- 平仓：触及 2σ 中轨、收盘站上 2.5σ 上轨、跌破成本 1.8×ATR、ROI ≤ −5%。

**03 4h 多头回踩 EMA20**
- 开仓：4h EMA20 > EMA50 且收盘在 EMA50 上方；近 4 根 4h 内低点踩到 EMA20 并收回其上；4h RSI 40–70；1h 收盘在 EMA20 上方且 RSI > 45。
- 平仓：2×4h ATR、4h 收盘跌破 EMA50（结构破坏）、ROI ≤ −6%、ROI ≥ 10%。

**04 唐奇安突破追踪**
- 开仓：1h 收盘突破前 24 根最高（用 `[1]` 排除当前 K 线自身）；4h 收盘在 DC55 中轨上方；1h Supertrend 多头且 4h ADX ≥ 20；RSI < 78（不追长阳）。
- 平仓：2×1h ATR、1h Supertrend 翻空、ROI ≤ −8%、ROI ≥ 12%。

**05 4h Supertrend 翻多**
- 开仓：4h Supertrend 由 −1 翻为 +1；1h 收盘 > EMA20 且 EMA20 > EMA50；4h RSI 42–72；4h ADX ≥ 18。
- 平仓：Supertrend 翻回 −1、2×4h ATR、ROI ≤ −8%、ROI ≥ 12%。

## 三、和合约模板的关系（能否直接用）

**不能直接复用**，原因有三处（都已核实）：

1. `spot_symbols` 表**没有** `strategy_template_id` 字段（`models/spot_symbols.go`），合约模板表 `strategy_templates` 与现货表之间没有绑定关系；现货模板存放在独立表 `spot_strategy_templates`，走 `/spot-quant/strategy-templates` 接口。
2. 现货只允许 `long` / `close_long` 两种规则类型（`service/spotquant/validation.go:116`），合约模板里的 `short` / `close_short` 规则导入现货会被直接拒绝；因此合约 5 个模板中的 4 个多空双向模板整体不可用。
3. 现货禁用合约专属变量 `FundingRate`、`Leverage`、`MarginType`、`PositionSide`、`LiquidationPrice`、`UnrealizedProfit`、`IsolatedWallet`、`MarketCondition`、`BasicTrend`（`spotFuturesOnlyIdentifiers`）。引用它们的表达式在现货环境直接报错。

可以复用的部分：**technologies 指标配置**（ma/ema/macd/adx/mfi/obv/cci/roc/kdj/rsi/kc/boll/donchian/atr/supertrend 全部通用）和 expr 语法本身。所以最省事的做法是"合约模板 → 保留 technology、删掉 short 规则、把 close_short 改成 close_long、去掉资金费率条件"。

## 四、启用建议（现货无杠杆，ROI 就是价格涨跌幅）

现货 ROI 不复用合约的 25/12（那是给 3 倍杠杆用的），按 1h/4h ATR 给建议值：

| 币种 | 1h ATR% | 建议 profit(%) | 建议 loss(%) | 建议单笔 usdt |
|---|---|---|---|---|
| BTCUSDT | 0.63% | 6 | 4 | 100–200 |
| ETHUSDT | 0.88% | 8 | 5 | 60–120 |
| BNBUSDT | 0.55% | 5 | 4 | 40–80 |

启用步骤（页面 `/spot-quant` → 币种）：
1. 选择模板 → 应用到币种（会写入 `technology` + `strategy`）；
2. 填 `usdt` 预算，设 `profit` / `loss`；
3. 打开 `spot_quant_enabled = 1`（同时要求至少一条启用的 `long` 规则，否则校验拒绝）。

**当前状态**：`spot_symbols` 共 802 个币，`enable=1` 为 0、`spot_quant_enabled=1` 为 0，5 个模板均为草稿形态，未绑定任何币种，不会自动下单。

## 五、导入 / 重新导入

```bash
curl -X POST http://127.0.0.1:3333/spot-quant/strategy-templates/import \
  -H "Authorization: <登录接口返回的 data.token（已自带 Bearer 前缀）>" \
  -H "Content-Type: application/json" \
  --data-binary @doc/spot-strategy-templates-20261117/01-spot-oversold-reclaim-long-1h.json
```

同名模板会 `updated` 覆盖，不会重复创建；`POST /spot-quant/strategy-templates/:id/rule-test` 可对单币种做表达式回放。
