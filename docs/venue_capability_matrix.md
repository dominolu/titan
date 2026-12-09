# GATE / BYBIT / LIGHTER / ASTER / DERIBIT / KRAKEN 能力清单

说明对象：GATE（原生元数据与 Gate CrossEx）、BYBIT、LIGHTER、ASTER、DERIBIT、KRAKEN。
盘点日期：2026-12-05。基线：`feat/bybit-connector-market-stream` 分支工作区。

本文分两类事实，不混写：

- **代码事实**：当前 Titan 工作区已实现的能力，可逐行核对（给出文件:行）。
- **线上事实**：2026-12-05 对 Gate CrossEx 生产端点的一次性只读探测结果。**该探测不代表
  CrossEx 在任何底层所上的行情或执行链路已验收**；CrossEx 底层所的真实链路验收状态见
  [Gate CrossEx 实盘验收](verification/2026-10-21/gate-crossex-live/README.md)（当时只验收
  Gate 底层所）。

接口级状态仍以 [connector/API_COVERAGE.md](../connector/API_COVERAGE.md) 为唯一事实来源；
本文只做跨所横向对照，不替代它，也不替代各次验证记录。

## 1. 总表

| 交易所 | 接入形态 | 行情 | 账户 | 下单 | 运行时可创建 | 可用程度 |
|---|---|---|---|---|---|---|
| GATE 原生 | 仅元数据 | 合约规则（tick/lot/面值） | — | — | — | 只作元数据源 |
| GATE CrossEx | 完整 broker | 有限档深度、BBO、成交、标记价、资金费 | 有 | 有 | `gate-crossex`、`gate-crossex-account` | **可实盘**（已验收） |
| BYBIT | 仅公开行情模块 | 有限档深度、成交、ticker、OI | 无 | 无 | **无工厂** | 只能录制/作行情源 |
| LIGHTER | 完整 broker + 全量原生接口 | 有 | 有 | 有 | `lighter`、`lighter-account` | 代码就绪，**真实私有未验收** |
| ASTER | 无直连 | — | — | — | — | **未接入** |
| DERIBIT | 仅 CrossEx 转发 | 经 CrossEx | 经 CrossEx | 经 CrossEx | — | 无直连 |
| KRAKEN | 仅 CrossEx 转发 | 经 CrossEx，仅增量书 | 经 CrossEx | 经 CrossEx | — | 无直连 |

## 2. GATE

### 2.1 GATE 原生（连接器之外的元数据源）

只有一条路径：`crates/titan-cli/src/metadata_transport.rs` 的 `GateFuturesMetadataTransport`。

| 项 | 内容 |
|---|---|
| 来源 | `GET /api/v4/futures/usdt/contracts`（`GATE_FUTURES_USDT_URL`） |
| 取用字段 | `name`、`quanto_multiplier`（一片合约的基础币面值）、`order_price_round`（价格步长）、`order_size_min`（最小张数）、`in_delisting` |
| 产出 | `VenueInstrumentFacts`：`price_tick`、`contract_multiplier`、`quantity_lot`（固定 1 张）、`min_quantity`、`linear_quote_currency=USDT` |
| 不支持 | 不管行情、不管账户、不下单；不覆盖 USDC 合约（`/futures/usdc/contracts` 需带 `Timestamp` 头） |

2026-12-05 只读核对：该端点返回 1038 个合约，`quanto_multiplier` 取值 0.0001～10000000 共 12 种，
因此"张数×面值"换算不能对任何所套用固定乘数。

### 2.2 GATE CrossEx（`connector/src/gatecrossex/`，feature `gatecrossex`）

定位：Gate 的统一执行层。一个 CrossEx 账户按 `EXCHANGE_BUSINESS_BASE_QUOTE` 形式的 symbol
（如 `BINANCE_FUTURE_BTC_USDT`）交易多家底层所的 FUTURE / SPOT / MARGIN。

**统一 `BrokerApi`（`gatecrossex/brokerapi.rs`）**

| 能力 | 状态 | 位置 |
|---|---|---|
| `ping` | 有，`/crossex/rule/symbols` | :314 |
| `get_instruments` | 有，保留 FUTURE/SPOT/MARGIN，含 tick/lot/min_size/min_notional | :322 |
| `get_ticker` / `get_tickers` | 有 | :365 |
| `get_order_book` | 有，按底层所校验档位 | :388 |
| `get_funding_rate` | 有 | :408 |
| `get_open_interest` | 有；Gate USDT/USDC 走公开期货 ticker `total_size` 换算 | :424 |
| `get_server_time` | **不支持** | :319 |
| `get_trades`（REST） | **不支持**，只能走 WS | :402 |
| `get_klines` | **不支持** | :405 |
| `get_funding_rate_history` | **不支持** | :417 |
| `submit_order` / `submit_orders` | 有（批量保留逐项结果） | :466 / :532 |
| `cancel_order` / `cancel_orders` | 有 | :548 / :569 |
| `cancel_all_orders` | 有：逐笔撤单后以空盘确认，仍有挂单即返回"待对账" | :581 |
| `cancel_all_after` | **不支持**（无交易所侧自动撤单） | :605 |
| `amend_order` | 有；不支持改止损价；改单后最多 3 秒轮询确认，超时返回未知 | :608 |
| `get_order` / `get_open_orders` / `get_order_history` | 有 | :679 / :701 / :721 |
| `get_fills` | 有 | :732 |
| `get_account` / `get_positions` | 有，区分合约、杠杆持仓、现货库存 | :754 / :757 |
| `set_leverage` / `get_leverage` | 有，按 FUTURE/MARGIN 路由 | :820 / :853 |
| `get_fee_rates` | 有 | :873 |
| `get_income_history` | 有：分页 `account_book` 后本地按 symbol 过滤；扫描上限超出即失败 | :912 |

**WS 频道（`gatecrossex/stream.rs:84`）**

- 公共：`order_book_{n}`、`ticker`（BBO，ABI 的 Ticker 不支持，必须用 Bbo）、`trade`、
  `mark_price`、`funding_rate`
- 私有：`order`、`position`、`asset`、`usertrades`；绑定 MARGIN 时追加 `margin_position`、
  `margin_interest`

**原生方法（`gatecrossex/native.rs`，另可用 `crossex_request` 调任意端点）**

rule symbols、rule risk_limits（必须传非空 symbols）、account、positions、margin/security
positions、position/margin leverage、fee、transfer coins/transfers/create_transfer、order 全生命周期、
open/history orders、history trades、account_book、history positions、margin interests、interest
rates、discount rates、ADL ranks、close_position、margin mode、isolated margin、convert，
`submit_order_results` / `cancel_order_results` 保留逐项结果。

**已知约束**

- 不支持 ISOLATED_EXCHANGE，需配置 `exchange_type = "OKX"` 等底层所并校验绑定范围。
- 不自动切换账户模式、不自动触发划转。
- 数量语义：CrossEx 订单数量是基础币；公共行情数量可能仍是底层所张数，需要乘数换算。
- 改单结果未知时交平台对账，不重发 PUT。

### 2.3 CrossEx 底层所能力（2026-12-05 线上只读探测）

**品种规模**（`GET /crossex/rule/symbols`，公开，HTTP 200，合计 12908 个 symbol，全部 `state=live`）

| exchange_type | 合计（个） | 分项 | 报价币种 |
|---|---:|---|---|
| GATE | 2605 | FUTURE 1037 / SPOT 1554 / MARGIN 14 | USDT |
| US（美股/ETF） | 2021 | STOCK 1481 / ETF 540 | USDT |
| HK | 1464 | STOCK 1464 | USDT |
| BINANCE | 1335 | FUTURE 809 / SPOT 512 / MARGIN 14 | USDT、USDC |
| OKX | 1316 | FUTURE 807 / SPOT 495 / MARGIN 14 | USDT、USDC |
| BYBIT | 1298 | FUTURE 917 / SPOT 381 | USDT、USDC |
| KR | 990 | STOCK 990 | USDT |
| **ASTER** | **559** | FUTURE 559 | USDT |
| HYPERLIQUID | 515 | FUTURE 515 | USDC |
| JP | 255 | STOCK 255 | USDT |
| **LIGHTER** | **203** | FUTURE 203 | USDC |
| **KRAKEN** | **193** | FUTURE 193 | **USD** |
| **DERIBIT** | **154** | FUTURE 151 / SPOT 3 | USDC、USDT |

FUTURE 合约的公共规则（同一端点按 exchange_type 汇总）

| 底层所 | 最小名义金额 | 强平费率 | 单品种最大挂单数 | RPI | 备注 |
|---|---|---|---|---|---|
| GATE | 规则未给 | 0.5% | 50 | 全部支持 | — |
| BINANCE | 5（少数 20/50） | 1.25%～2.5% | 100 | 部分支持 | 强平费率按品种分档，不能取单一值 |
| OKX | 规则未给 | 0.5% | 100 | 不支持 | — |
| BYBIT | 5 | 0.5% | 100 | 多为支持 | — |
| **ASTER** | **5** | **2.5%（全批次最高）** | 100 | 不支持 | — |
| **DERIBIT** | 规则未给 | 1% | 100 | 不支持 | — |
| **KRAKEN** | **1** | 0.5% | 100 | 不支持 | 报价为 USD，不是 USDT/USDC |
| **LIGHTER** | **10** | 1% | 100 | 不支持 | USDC 计价，公开层会把 CrossEx 合约映射成"股票型永续"（如 `LIGHTER_FUTURE_TSM_USDC`） |
| HYPERLIQUID | 10 | 0.5% | 100 | 不支持 | USDC 计价 |

**公共行情频道**（2026-12-05 对 `wss://api.gateio.ws/ws/crossex/public` 逐所订阅实测；
`✓`=订阅成功且有 update，`✗`=服务端明确拒绝）

| 频道 | ASTER | DERIBIT | KRAKEN | LIGHTER | BYBIT | GATE | HYPERLIQUID |
|---|---|---|---|---|---|---|---|
| `order_book_1..20` | ✓ 1/5/10/20 | ✓ 1/5/10/20 | **✗ 全部** | ✓ 1～400 | **仅 1** | 1～100 | **仅 1～20** |
| `order_book_update` | **✓ 无初始快照** | ✓ 首帧 `snapshot=true` | ✓ 首帧 `snapshot=true` | 未测（已有 1～400 快照） | 未测 | 未测 | 未测 |
| `ticker`（BBO） | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `trade` | 订阅成功但窗口内无成交 | ✓ | ✓ | ✓ | 订阅成功，无成交 | 订阅成功，无成交 | ✓ |
| `mark_price` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| `funding_rate` | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |

服务端拒绝原文（用于固定预期）：

- ASTER：`Aster just support [1,5,10,20] level snapshot orderBook`
- DERIBIT：`Deribit just support [1,5,10,20] level snapshot orderBook`
- KRAKEN：`Kraken does not support snapshot orderBook levels, use order_book_update instead`
- LIGHTER：1/5/10/20/50/100/400 全部接受
- BYBIT：`Bybit just support [1] level snapshot orderBook`
- GATE：`Gate FUTURE just support [1,5,10,20,50,100] level snapshot orderBook`
- HYPERLIQUID：`Hyperliquid just support [1,5,10,20] level snapshot orderBook`

**探测得到的协议结构差异**

- 成交 `trade` 的 `i` 字段在 KRAKEN 上是 UUID 字符串，在其他所是数值 ID；解析不能假设类型。
- 所有所的公共行情数量都是基础币、精度为十进制字符串；Gate USDT 与 OKX 例外，需要乘数换算
  （代码见 `gatecrossex/market_units.rs`）。ASTER、DERIBIT 实测在 CrossEx 口径下已是基础币，
  但仍未在代码中确认单位与乘数，配 `market_quantity_multipliers` 前必须逐品种核对。
- KRAKEN 与 ASTER 需要 `order_book_update` 增量书模式：KRAKEN 首帧是完整快照（`snapshot=true`），
  后续 `U`/`u` 严格 +1；**ASTER 没有初始快照，首个增量到达时盘口是空的一侧**——把增量当有限档
  快照会输出不完整盘口。

### 2.4 代码与线上事实的当前差异（必须改代码，不能只改文档）

`gatecrossex/stream.rs:94` 的 `validate_depth` 与线上行为有四处不一致：

| 底层所 | 代码允许 | 线上实际 | 影响 |
|---|---|---|---|
| ASTER | 不支持（落入兜底报错） | 1/5/10/20 | 现在订阅 ASTER 深度直接报错 |
| HYPERLIQUID | 1/5/10/20/30/50/100/400 | **仅 1/5/10/20** | 订阅 50 以上会被服务端拒绝，表现为订阅失败而非配置错误 |
| KRAKEN | 不支持 | 不支持有限档，但有增量书 | 现状与线上一致，仅缺增量书实现 |
| DERIBIT | 1/5/10/20 | 1/5/10/20 | 一致 |

`gatecrossex/market_units.rs:33` 的数量换算表列出 `BINANCE | BYBIT | HYPERLIQUID | LIGHTER => 1.0`，
未覆盖 ASTER / DERIBIT / KRAKEN，这三所使用 FUTURE 盘口时会报
`public futures quantity unit requires a verified market_quantity_multipliers override`。
该行为是安全的（拒绝而非猜乘数），但要让三所可用必须补校验后的乘数或显式 override。

## 3. BYBIT 直连（`connector/src/bybit/`，feature `bybit`）

| 项 | 内容 |
|---|---|
| category | `spot` / `linear` / `inverse` 三套 V5 端点 |
| WS 主题 | `orderbook.{1\|50\|200\|500}.{symbol}`、`publicTrade.{symbol}`、衍生品的 `tickers.{symbol}` |
| REST | 盘口镜像（1/50/200/500 档）、`open-interest` 轮询 |
| 序号语义 | 增量 `u` 必须等于上一条已发布 `u`+1；断裂发布 `StreamInvalidated` 后重取镜像，**不断连接**；落后镜像丢弃，重复帧忽略；缓冲上限 256 帧 |
| 发布事件 | Depth、Trade、BBO、FundingRate（取自 tickers）、`OpenInterest`（REST 轮询） |
| 入口 | `connector::market_stream::start_bybit_market_stream`（`market_stream.rs:692`） |
| 采集端 | `collector/src/bin/book.rs:126` 按 `bybit_spot` / `bybit_linear` / `bybit_inverse` / 裸 `bybit`→linear 分发 |

**缺口**

- 无下单、撤单、查单、改单；无私有 WS、无 listenKey、无订单管理器、无账户。
- 无 `market_runtime` / `account_runtime` 工厂，管理端账户表单白名单
  （`crates/titan-cli/src/management/catalog.rs:27`）也没有 `bybit`。
- 无 K 线、无批量行情；`allLiquidation` 未订阅。
- 从未连接生产端点录制，`u` 语义只有注入帧与真实 socket 单元测试支撑。

## 4. LIGHTER 直连（`connector/src/lighter/`，feature `lighter`）

### 4.1 统一层能不能做什么

| 能力 | 状态 |
|---|---|
| `get_instruments` / `get_ticker(s)` / `get_order_book` / `get_trades` / `get_klines` / `get_funding_rate(_history)` / `get_open_interest` | 有（盘口和行情快照从 WS 完整订阅读取） |
| `submit_order` | 有：限价、IOC、post-only；无价格的市价请求被拒绝，要求显式价格的 IOC 限价 |
| `submit_orders` | 仅接受单笔，多笔直接拒绝（不伪造原子批量） |
| `cancel_order` / `cancel_orders` / `cancel_all_orders` | 有；写后只读确认，不重发写请求 |
| `amend_order` | 有：新总量含已成交部分，价格与数量同时确认 |
| `get_order` / `get_open_orders` / `get_order_history` / `get_fills` | 有 |
| `get_account` / `get_positions` | 有；`get_positions` 只投影 USDC 永续 |
| `get_server_time` | **不支持** |
| `set_leverage` | **不支持**（不改账户模式或杠杆） |
| `cancel_all_after` | **不支持** |
| `get_fee_rates` | **不支持**（Standard/Premium 费率不同） |
| `get_income_history` | **不支持** |
| 触发单改单 | **不支持** |

启动校验（`lighter/mod.rs:1064`）：账户必须是 Simple USDC 模式、无逐仓持仓、无非 USDC 资产，
否则直接拒绝，不自动切换。

### 4.2 WS 与原生层

- 公有：`order_book`、`trade`、`market_stats`（含标记价与资金费），连接带 `readonly=true`。
- 私有：`account_all_orders`、`account_all_trades`、`account_all_positions`、`user_stats`，
  四个频道都拿到有效初始确认才发布 ready。
- 原生 HTTP：`lighter/native_generated.rs` 共 **104** 个命名操作（91 exchange + 13 explorer），
  不经过统一模型裁剪。
- 原生 WS：`lighter/native.rs:4` 的 `WEBSOCKET_CHANNELS` 共 **25** 个频道，含 `rfq`、
  `live_points`、`pool_data`、`account_spot_avg_entry_prices`、`candle`、`mark_price_candle` 等。
- 签名：`signer_native_generated.rs` 绑定 **23** 类交易（订单、分组单、撤单、改单、转账、提现、
  子账户、池创建/更新/份额、质押、杠杆、保证金、integrator、账户配置、二元期权），
  通过官方 `lighter-go` C 库，仅加载本地校验过摘要的库。

**验收状态**：公开行情/历史通过；**真实私有账户、下单/撤单与恢复流程尚未验收**。signer 需先在
编译服务器用 `scripts/build_lighter_signer.sh` 构建。

## 5. ASTER

- Titan 中**没有**任何 ASTER 代码。仅出现在路线图
  [跨所实现计划](cross_venue_implementation_plan.md) 批次 C 与
  [perp DEX 调研](perp_dex_research.md)（HMAC-SHA256 + listenKey，形似 Binance 但签名字节、
  listenKey 生命周期都要单独验收）。
- CrossEx **确实支持** ASTER：FUTURE 559 个，全部 USDT，`support_cross=true`，最小名义 5，
  强平费率 2.5%（比 BINANCE 常规 1.25%～1.5% 明显高），最小档位 1，最大 20 档。
- ASTER 在 CrossEx 的 `order_book_update` **没有初始快照**，盘口必须自己从 REST 或其他途径
  建立，或者只在增量模式下维护。这一点决定了"接入 ASTER 深度"不是配置问题而是实现问题。

## 6. DERIBIT

- 无直连代码。CrossEx 中：FUTURE 151 + SPOT 3，USDC/USDT 计价，最小档位 1，最大 20 档，
  强平费率 1%，不支持 RPI。
- 有限档深度和增量书都有初始快照（实测 `snapshot=true` 首帧），是这几所里最好接的一个。
- CrossEx 只暴露**永续/期货**，没有 Deribit 真正的特色：期权链、Greeks、期限结构、组合保证金。
  要这些能力必须自建 Deribit 原生连接器。

## 7. KRAKEN

- 无直连代码。CrossEx 中：FUTURE 193 个，**报价币种是 USD**，不是 USDT/USDC——这是跨所配对
  和抵押换算要单独处理的点。
- **没有有限档快照**（服务端明确拒绝所有 `order_book_{n}`），只有 `order_book_update`
  增量书：首帧 `snapshot=true`，之后 `U`/`u` 严格 +1，数量为 0.0 表示删档。
- 成交 `trade` 的 `i` 是 UUID 字符串。
- 最小名义 1（这批里最低），强平费率 0.5%。

## 8. 跨所策略可用性

| 场所 | 能否作为策略腿 | 依据 |
|---|---|---|
| GATE CrossEx（代理上面的 8 家） | 能，已验收 | 2026-10-21 实盘记录，仅验收 Gate 底层所 |
| BYBIT 直连 | 不能（无账户/下单） | `bybit/mod.rs` 明确 market-only |
| LIGHTER 直连 | 能，但真实私有未验收 | `docs/exchange_onboarding.md` |
| ASTER / DERIBIT / KRAKEN 直连 | 不能（无实现） | — |

[跨所配对与数据](cross_exchange_mm_venue_pair_and_data.md) 也写明：跨所策略不支持
CrossEx/Backpack/Lighter 作为直连腿。因此 **KRAKEN 与 DERIBIT 目前只能通过 CrossEx 单账户
内部配对使用，不能作为独立交易所腿。**

## 9. 补齐顺序与工作量

1. **CrossEx 深度表与线上对齐**（小）：按 2.4 修正 ASTER、HYPERLIQUID 档位；给
   ASTER/DERIBIT/KRAKEN 补校验后的数量乘数或强制显式 override；KRAKEN 增量书单独开关。
   这是让这四所在 CrossEx 内真正可用的最短路径。
2. **BYBIT 直连补齐**（中）：私有 WS + listenKey + 订单管理器 + 两个 runtime 工厂 + 目录白名单，
   协议基础已具备，缺的是执行侧。
3. **ASTER 直连**（中）：协议形似 Binance 但不是 Binance，需独立 HMAC 与 listenKey 验收。
4. **DERIBIT 原生**（大）：期权元数据、Greeks、期限结构，是唯一会扩大产品品类的一项。
5. **KRAKEN 原生**（中）：现货/期货增量书 + 非 USD 抵押换算。

## 10. 证据与复现

线上探测是只读的，脚本不写入仓库（公开文档只保留结论）：

1. 合约规则：`GET https://api.gateio.ws/api/v4/crossex/rule/symbols`，按 `exchange_type` 与
   `business_type` 汇总。
2. 公共行情：连接 `wss://api.gateio.ws/ws/crossex/public`，发
   `{"time":<秒>,"event":"subscribe","channel":"<频道>","payload":["<symbol>"]}`，观察
   `event=subscribe|update` 的 `result.status` 与首帧字段。
3. Gate 原生元数据：`GET https://api.gateio.ws/api/v4/futures/usdt/contracts`。

一次探测只说明当时那一个品种的表现；"订阅成功但窗口内无成交"不能记为"无成交频道"。
任何"已验证"结论都必须有对应 `docs/verification/` 记录，本文不代行。

## 11. 维护规则

- 改 `gatecrossex/stream.rs::validate_depth`、`market_units.rs` 或新增 venue 时，同步更新本文
  第 2.3、2.4 节与 [connector/API_COVERAGE.md](../connector/API_COVERAGE.md)。
- 线上探测结论必须写日期；交易所可以在不通知的情况下改变档位上限或频道行为。
- 不得把线上探测结论写成"已验收"，也不得用 CrossEx 的可用性代替直连交易所的可用性。
