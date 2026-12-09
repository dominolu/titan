# Broker 分层与接入规范

状态：草案（2026-12-05）。本文是 `connector` crate 的接入规范与分层重构方案，**代码尚未按本文改动**。
方向确定于用户结论：**统一的 WS 传输层 + 统一的 REST 传输层，业务端只解决各家信息差异性**。

事实来源不变：[connector/API_COVERAGE.md](../connector/API_COVERAGE.md) 是接口级状态唯一来源，
[venue_capability_matrix.md](venue_capability_matrix.md) 是跨所横向对照，本文不替代二者。
本文只规定**怎么分层、每层归谁、迁移顺序**。

## 1. 分层

四层，只有一个方向：上层不知道具体交易所的名字。

| 层 | 职责 | 位置 | 状态 |
|---|---|---|---|
| L0 传输 | HTTP/WS 连接、帧上限、心跳、退避、拒绝（418/429/503）、错误归一 | `transport.rs` | 部分建成，见 §3 |
| L1 协议骨架 | 订阅集、就绪屏障、缺口→失效→re-epoch、快照桥接、私有事实发布 | 待建 | 未建 |
| L2 venue 适配 | 签名、端点、报文、字段/单位、账户模式校验 | `src/<venue>/` | 已有，保留 |
| L3 生命周期 | 工厂、dyn 适配器、独立 runtime、stop deadline、health | `market_runtime` / `account_runtime` | 已建成，不动 |

**L2 是唯一允许出现交易所差异的地方**（签名算法、URL、字段名、精度/乘数、账户模式）。
L0/L1 出现 `if venue == ...` 即为设计错误。

现状违背这条的地方：OKX、Binance、Hyperliquid 的主链路**完全绕过 L0** 自己 `connect_async`
并手写读写循环（8 处 `connect_async` 调用点，见 §3），这是“每家实现一套”的主因。

## 2. 三条不统一的真实成本

只列会导致**错误行为**的差异，纯重复代码不在此列。

### 2.1 REST 错误语义漂移（P0，影响下单对账）

`ApiError::outcome_unknown()` 决定“结果未知的订单是否交给对账”。各家的传输错误映射不一致：

| venue | 传输错误映射 | `outcome_unknown()` | 实际后果 |
|---|---|---|---|
| Binance | `ApiError::transport()`（[brokerapi.rs:83](../connector/src/binancefutures/brokerapi.rs#L83)） | `code="TRANSPORT"` → **true** | 正确 |
| OKX | `ApiError::transport()`（[brokerapi.rs:29](../connector/src/okx/brokerapi.rs#L29)） | **true** | 正确 |
| Hyperliquid | `ApiError::new(..,"TRANSPORT",..)`（[brokerapi.rs:42](../connector/src/hyperliquid/brokerapi.rs#L42)） | `status=None` → **false** | **超时被判为确定失败** |
| 其他 | `ApiError::new(..,"ERR",..)` | false | 同上 |

### 2.2 传输层三套，且帧上限不同

| 路径 | 连接超时/读超时 | UA | redirect | 拒绝(429…) | 帧上限 |
|---|---|---|---|---|---|
| `venue.rs::http_client`（Lighter/Backpack/CrossEx） | 5/15s | 有 | none | 无 | — |
| OKX / Binance / Bybit 各自 builder | 5/10s | 无 | 默认跟随 | 各自接 | — |
| `market_stream.rs:174` 第 4 套 | — / 10s | 无 | 默认 | 无 | — |
| `transport::WsConfig`（Bybit 行情） | — | — | — | 有 | 8 MiB |
| 老路径 `connect_async` 默认（OKX/Binance/HL） | 默认 | — | — | — | 16 MiB |
| CrossEx 两处裸连接 | 10s | — | — | — | 默认 |

同一家交易所，行情走老路径、订阅走新路径，帧上限就不同；这对深度帧是可达的真实边界。

### 2.3 就绪与断流语义靠各自保证

`PrivateStreamReady` 是账户 READY 与 reconcile 的屏障。当前语义各不相同且无规范约束：
OKX 需 `login` + `orders`/`positions`/`account` 三频道全 ACK（[private_stream.rs:80](../connector/src/okx/private_stream.rs#L80)）；
Binance 需 listenKey 建好且收到帧；Backpack 需初始 position image；Hyperliquid 订阅即生效。
这些差异是**必要的**，但“何时算就绪、超时怎么办”必须由 L1 统一定义，否则新 venue 只能照抄某一家。

## 3. 目标形态

### 3.1 L0：传输层（合并现有实现，不新增第三套）

`transport.rs` 已有 `WsTarget`/`WsConfig`/`keep_connection`/`VenueBanned`。按下列方式补全并**删除重复实现**：

**REST**：把 `venue.rs::http_client` 提升为唯一构造入口（移入 `transport.rs`），三套 builder 删除。
- 超时 5s/15s、UA `titan-connector/<ver>`、`redirect(none)`、无 URL 回显。现有 5/10s 的差异统一到 5/15；
  10s 读超时对 OKX 批量操作偏紧，这不是“顺手调整”，是有意的行为变更，需在验收记录中列出。
- `VenueBanned::from_http_response` 在此层**强制**调用，不再由各 venue 决定。
- 错误归一：`TransportError { kind, status, code }` + `impl From<TransportError> for ApiError`，
  只用于决定 `outcome_unknown`：`Timeout/Disconnected/5xx/408/425/429` 为 unknown，
  `4xx 业务错误/JSON 解析失败` 为确定失败。各 venue 的 `XxxError::Reqwest` 分支删掉，
  改为 `?` 走这一条映射。

**WS**：以 `WsTarget` 为唯一连接入口，补两项能力后替换 8 处 `connect_async`：
- `WsTarget::authenticated`：连接后先发送一条认证报文，等待一个就绪帧（由 venue 提供谓词），超时即失败。
  这一步把 OKX 的 `login`、CrossEx 的 `login`、Binance 的 listenKey URL 组装全部收进同一流程。
- `WsConfig` 默认值统一为 8 MiB；需要更大帧的 venue 显式配置，不允许“忘了设就等于 16 MiB”。

**不做**：不把 `tokio_tungstenite` 的读写拆包对 venue 公开，也不做通用的 `subscribe` DSL——
订阅报文是 L2 的事，`WsTarget::subscribe` 只负责“连接打开后原样发送这些字符串、重连后重发”。

预计净删：约 6 处手写 `select!` 读写循环与 3 套 `reqwest::Client::builder`，约 -600～-900 行。

### 3.2 L1：协议骨架（新增，唯一的新抽象）

只抽象**跨交易所同构**的部分，四件事，全部与报文无关：

1. **订阅集**：`Desired { market: Map<Symbol, Set<Kind>>, accounts: Set<Symbol> }` →
   规划出 `ConnectionPlan { url, authenticate, subscribe_messages, heartbeat }`。venue 只实现
   `plan(&Desired) -> Vec<ConnectionPlan>`（Bybit/CrossEx 需要的多连接、按频道分组都在这里）。
2. **就绪屏障**：`ReadyGate` 用“需要哪些 ACK/首帧”的集合判定，全部满足才发 `PrivateStreamReady`；
   超时=失败，不静默放行（§3.3 不变式 4）。
3. **缺口与失效**：`SequenceGuard` 由 venue 提供判定函数（Binance `pu`、OKX `prevSeqId`+checksum、
   Bybit `u`+1、Lighter `begin_nonce`），骨架负责 `StreamInvalidated` + epoch 递增 + 缓冲重放。
   有限档无序号（CrossEx）由 venue 声明“无序号”，骨架显式使用零序号。
4. **事实发布**：行情走 `NativeMarketBatch` 优先 / `FeedBatch` 回退，账户走 `AccountPublication`；
   单位（`OpenInterestUnit`、`DecimalUnit`）是发布时必填字段，不从数字推断。

不抽象、明确留给 L2：签名算法、URL、报文结构与字段名、精度/乘数、账户模式校验、
订单状态机的 venue 差异。

### 3.3 接入不变式（新 venue 必须满足，评审逐条打勾）

1. 不直接依赖 `tokio_tungstenite` / `reqwest`，只能经 L0。
2. 传输错误只经 `TransportError → ApiError`，不自定义映射。
3. 写请求的结果未知必须表现为 `outcome_unknown()`；不确定即为 unknown，不得判为失败。
4. 私有流未满足就绪条件时不得发 `PrivateStreamReady`；超时失败关闭，不靠计时放行。
5. 缺口只能发 `StreamInvalidated`，不得静默跳过或静默重建盘口。
6. 精度/乘数只能来自 venue 自身字符串（`*_exact`），`f64` 仅用于观测与展示。
7. 不支持的能力显式 `UNSUPPORTED`，实现 `BrokerApi` 的缺省方法不得“看起来成功”。
8. `BrokerApi` 中语义与账户模式相关的钩子（`validate_account_configuration`、
   `get_account_position_mode`、`position_currency`）必须显式实现或显式返回错误。

第 8 条是当前真实缺口：这三个都有“返回 `Ok`/`Unknown`/`None`”的缺省实现，
OKX 与 Binance 认真实现了账户模式校验，未实现的 venue 则**静默通过**。

## 4. 迁移顺序（每步独立可验收）

| 步 | 内容 | 删除 | 验收 |
|---|---|---|---|
| S1 | `TransportError` + 唯一 `http_client` + 强制 `VenueBanned` | 3 套 builder、各家 `Reqwest` 分支 | 单测：各状态码 → `outcome_unknown`；连接器全量测试 |
| S2 | `WsTarget::authenticated` + 统一 `WsConfig` | OKX/CrossEx 两处 login 前导 | 单测：就绪超时、ACK 不匹配 |
| S3 | OKX → `WsTarget`（公共流先做，私有流后做） | `public_stream.rs`/`private_stream.rs` 读写循环 | **需重跑** OKX 主网私有流验收（B-02 见 [blocking_issues.md](blocking_issues.md)） |
| S4 | Binance → `WsTarget` | `market_data_stream.rs`/`user_data_stream.rs` 连接段 | **需重跑** Binance 主网验收 |
| S5 | Hyperliquid → `WsTarget` | `ws.rs` 连接段 | **需重跑** HL 主网验收 |
| S6 | 引入 `ReadyGate`/`SequenceGuard`，先接一个新 venue 验证抽象 | — | 新 venue 的接入文档只需 §3.3 清单 |

S1/S2 是纯增量，不动已验收路径，**建议先做**（改动面小、直接修掉 §2.1 的正确性问题）。
S3–S5 是机制迁移，属于“改动小但必须重跑实盘验收”的一类，不应与功能改动同批。

S6 之后，`docs/exchange_onboarding.md` 与 `connector/TESTING_TEMPLATE.md` 的接入步骤可以合并成
“§3.3 清单 + 用例表”两份，这是文档收敛的落点。

## 5. 已知边界

- **L1 不会统一订单状态机**。`ordermanager.rs` 在 OKX/Binance/BinanceFutures/Hyperliquid
  之间高度相似（`removed_by_ws`/`removed_by_rest` 双确认、终态 GC），但合并它需要先定义
  “什么算同一订单”，属于平台层语义（`AccountService` 已有该定义），本轮不做，避免抽象过早。
- **不同 venue 的连接数量本质不同**：Binance 生产环境拆 public/market/private 三条连接，
  OKX 是一条公共 + 一条私有，Bybit 单连接。`ConnectionPlan` 是 Vec 而非单个，正是为此。
- **不追求“零重复”**：`msg/` 下的结构体按交易所各写一份是正确代价，compress 它等于把 schema 差异
  压进一个带 `Option` 的联合体，会让每条新字段都影响全部 venue。
- **不引入编译期注册**：工厂仍是静态 `Vec`（§4 之外的现状），换掉它需要动 `TradingRuntime`
  装配，与本方案的收益不成比例。

## 6. 工厂注册：固定同步清单

`connector_type` 字符串 → 构造函数。缺任一处不会编译失败，只会运行时不可用，因此列为硬约束。

新增一个 venue 必须同时改 4 处：

1. `Cargo.toml` 的 `features.default` 与 `[features]`
2. `market_runtime.rs::venue_market_factories()` — 行情（`"<venue>"`）
3. `account_runtime.rs::venue_account_factories()` — 账户（`"<venue>-account"`）
4. `crates/titan-cli/src/management/catalog.rs:27` 的 `validate_profile` 白名单

Bybit 就是 1、2 有、3、4 无的实例：能录制行情，不能作为账户或策略腿。
建议在 S6 之后加一条编译期或测试期断言（`factories()` 长度与白名单集合一致），把这份清单从约定变成门禁。

## 7. 文档收敛

| 内容 | 归属 |
|---|---|
| 分层、接入不变式、迁移顺序 | 本文 |
| 接口级状态 | [connector/API_COVERAGE.md](../connector/API_COVERAGE.md)（需补 Bybit/CrossEx/Backpack/Lighter，当前只覆盖三家且停在 2026-09-07） |
| 接入步骤与用例 | [connector/TESTING_TEMPLATE.md](../connector/TESTING_TEMPLATE.md) + 本文 §3.3 |
| 各家能力横向对照 | [venue_capability_matrix.md](venue_capability_matrix.md) |
| 协议陷阱与已验证结论 | [memory/engineering.md](memory/engineering.md)（只沉淀结论，不写规范） |
| 新的接入指南 | [exchange_onboarding.md](exchange_onboarding.md)（后续并入本文 §3.3 清单） |

新增或修改交易所时，只更新 `API_COVERAGE.md` 的状态，并按 §3.3 打勾；本文不逐接口记录状态，
避免出现第二个事实来源（[API_GAP_ANALYSIS.md](../connector/API_GAP_ANALYSIS.md) 已因此废弃）。
