# CrossEx 跨所套利数据分析服务技术设计

日期：2026-12-08
状态：**首版定向验收已记录；当前工作树的事件契约与 pair 预算修正尚待 `titan-build` 复验**
范围：Titan 内由 `TradingRuntime` 管理的跨所市场筛选与统计分析服务；不包含策略执行与实盘授权。

## 1. 目标与设计结论

新增 `titan-crossex-service`，作为运行在 Titan 节点进程内的服务 crate。它从现有
`MarketService` 订阅指定行情源、指定品类和指定数据类型，经 EventEngine 消费行情，维护
跨所组合视图并发布候选机会分析事件。

```text
titan serve node
└── TradingRuntime
    ├── EventEngine                         已有：运行时创建、启动、关闭
    ├── MarketService                       已有：行情源、连接器和行情发布
    └── CrossExService                      新增：市场范围、组合筛选、统计分析
         ├── 订阅指定 BBO / 深度等行情事件
         ├── 维护有效报价与组合统计状态
         └── 发布版本化候选机会事件 → EventEngine
```

服务只产生**分析事实和候选机会**。它不持有账户连接、不管理订单、不下单，也不替代
策略作最终交易决策。后续策略可以订阅候选机会并结合持仓、预算和业务状态决定是否形成
交易意图；这不属于本阶段实现范围。

本设计把“全市场”定义为**配置所选行情源和品类下的完整标的集合**，不是默认扫描所有
交易所和所有产品。当前跨所价差扫描可只订阅 BBO。需要估算更大成交量的滑点时，再为
配置选中的候选标的增加深度订阅。

## 2. 当前实现基线

Titan 已有以下可复用部件：

- `TradingRuntime` 是应用组合根，负责 EventEngine、MarketService 等组件的生命周期。
- `titan-market-service` 按 `MarketSourceDefinition` 管理行情连接器；行情以有版本的事件发布。
- `MarketInstrumentBinding` / `InstrumentSnapshot` 已保存 `asset_id`、tick、lot、合约乘数、
  最小量、最小金额和报价币等事实，应直接复用，不在分析服务中重复换算和维护副本。
- `EventEngine` 已有有界异步 lane、事件路由、QoS、队列健康和订阅生命周期接口。
- `collector` 用于独立采集录制、回放和质量检查；它不是该实时分析服务的进程或事件总线。

此前 CrossEx 骨架只有 `enabled`，并把固定五类行情事件送进只计数的 lane；它不代表全市场
扫描或统计分析。当前工作区已将其替换为配置化 BBO universe、增量 pair 分析、滚动统计、
失效处理和版本化机会事件发布。此前首版定向验证见[验证摘要](verification/2026-12-08/crossex-analysis/README.md)；
该摘要不覆盖本轮后续源码修正。
[实现入口](../crates/titan-crossex-service/src/lib.rs)

## 3. crate 职责与依赖规则

```mermaid
flowchart LR
    CLI["titan-cli / TradingRuntime"] --> EE["titan-event-engine"]
    CLI --> MS["titan-market-service"]
    CLI --> CX["titan-crossex-service"]
    CON["connector"] --> MS
    CON --> DOM["titan-domain-types"]
    CX --> EE
    CX --> MS
    CX --> CORE["titan-core-types"]
    MS --> CORE
    MS --> DOM
```

`titan-crossex-service` 是库 crate，不是独立进程。它只依赖事件、行情和核心类型契约，
不依赖 `titan-cli`、`connector`、`titan-account-service`、`titan-strategy-runtime`、
`collector` 或执行实现。`TradingRuntime` 注入依赖并组合生命周期，避免服务间形成依赖环。

首版不再拆出通用 `analytics-engine`、消息中间件、独立数据库或新的抽象框架。服务内部
用 Rust module 划分下列职责；只有纯统计计算确有回测、研究或其他消费者需要复用时，才
考虑将该算法模块另拆为库 crate。

| 模块 | 责任 |
| --- | --- |
| `config` | 解析并校验来源、品类、数据类型、时效和统计参数 |
| `universe` | 将配置解析成冻结的行情源、标的和跨所可比组 |
| `ingest` | 解码已有 Market ABI 事件并校验 source、asset、时间戳和序号 |
| `state` | 保存每个标的的最新 BBO、有效性和有界统计窗口 |
| `candidate` | 按经济资产索引计算受更新影响的跨所组合 |
| `analysis` | 计算方向价差、样本统计和可选成本估算 |
| `publisher` | 发布机会更新、撤销和数据失效事件 |
| `health` | 提供服务状态、队列积压、数据年龄和候选数指标 |

## 4. 配置与市场范围

CrossEx 配置必须声明数据服务扫描范围以及订阅种类。以下是
`ApplicationConfig.crossex_service` 的可用 TOML 形状；`CrossExServiceConfig` 严格反序列化，
未知字段会导致配置失败：

```toml
[crossex_service]
enabled = true
market_sources = ["venue_a_perp", "venue_b_perp"] # MarketSourceDefinition.source_key
product_kinds = ["linear_perpetual"]
market_data = ["bbo"]
max_quote_age_ms = 250
max_cross_leg_skew_ms = 100
minimum_samples = 120
sample_interval_ms = 1000
lookback_seconds = 3600
max_pairs_per_asset = 16
max_total_pairs = 100000 # 有方向 pair 状态总数；每个无序腿组合占两个状态
max_total_samples = 5000000
lane_capacity = 8192

[[crossex_service.instruments]]
source_key = "venue_a_perp"
asset_id = 1
economic_asset_key = "BTC"
product_kind = "linear_perpetual"

[[crossex_service.instruments]]
source_key = "venue_b_perp"
asset_id = 17
economic_asset_key = "BTC"
product_kind = "linear_perpetual"
```

每个被选行情源中的标的都要通过 `(source_key, asset_id)` 显式映射到经济资产和品类；`asset_id`
仅为示例。`market_sources` 中每个已启用来源的全部绑定标的都必须显式配置身份，
`product_kinds` 决定哪些标的进入分析。选择器只过滤配置与 MarketService 已知并启用的市场源和标的。来源标识使用
`source_key`，不使用账户 broker 标识，因为这里选的是公共行情流。首版只接受
`market_data = ["bbo"]`；请求尚未实现的深度输入会在配置校验阶段失败。

### 4.1 经济资产与品类身份

当前 `MarketInstrumentBinding` 有本地 `asset_id` 和交易单位，但没有明确的跨所经济资产
键和产品品类。`asset_id` 是行情路由身份，不能直接用来判断两个交易所标的是同一基础
资产；symbol 字符串也不能作为可靠归一规则。

实现前必须为每个扫描标的提供明确的 `economic_asset_key` 和 `product_kind`。首选把它们
作为市场标的目录里的权威元数据；若本轮不扩展市场模型，可先在 CrossEx universe 配置中
通过 `(source_key, asset_id)` 建立明确映射。两种来源必须二选一并经过冲突校验，禁止按
symbol 后缀或字符串相似度猜测。单位、tick、lot、乘数、报价币继续从既有市场绑定读取，
不要复制进 CrossEx profile。

品类及可比性首版建议保守限定为同经济资产、同产品类型、同报价币的线性永续合约。现货、
币本位、反向合约、不同结算币、不同抵押域或需要 FX 换算的组合先拒绝，不用隐式换算把
它们放进同一统计池。扩大范围要增加明确的单位、价格基准和风险语义后再做。

### 4.2 配置校验

启动前冻结并校验配置：

- 引用的 `source_key` 必须存在且启用；筛选后的标的不能为空。
- 每个 `(source_key, asset_id)` 必须唯一，经济资产键和品类必须有明确值。
- 请求的数据类型必须由该行情源支持；不支持时启动失败并报告来源和类型，不静默忽略。
- 可比较的腿必须满足报价币、产品类型和必要单位约束；缺事实或冲突时拒绝该组合。
- 时效、样本窗口、采样间隔、候选上限及 lane 容量必须为正并通过边界关系校验。
- 使用数据源定义版本、市场绑定摘要、品类映射版本和分析参数生成配置身份；运行中不
  静默变更定义。

动态发现交易所新合约不是首版默认能力。若需求要求在进程运行中自动发现并纳入新标的，
需先由 MarketService 提供可版本化的目录更新和安全订阅生命周期；CrossEx 服务仅响应
目录更新，不直接调用交易所 API 自行发现。

## 5. 行情订阅与实时状态

启动顺序如下：

1. `TradingRuntime` 创建、注册事件目录并启动 EventEngine。
2. 创建并启动配置中启用的 MarketService 行情源。
3. CrossEx 服务解析 universe；为选中 `asset_id` 安装行情事件 lane，然后通过
   `MarketService.subscribe` 申请配置的数据类型。
4. 初始行情/快照完成后，逐标的建立有效报价状态；未获得有效数据前不计算机会。
5. 关闭时先解除 CrossEx 自己持有的行情订阅、停止并 join 事件 lane，再由运行时停止
   MarketService，最后关闭 EventEngine。

服务不得另开 WS 连接或复制 connector 内的序号校验、盘口重建和重连逻辑。MarketService
继续拥有行情连接与订阅引用计数；CrossEx 只持有订阅句柄和派生状态。创建 lane 后再申请
上游订阅，避免首个快照在路由安装前到达。任一订阅失败时，撤销已经成功取得的订阅并移除
lane，整个启动失败，不以部分 universe 正常运行。

### 5.1 BBO-only 首版

当前跨所筛选若只需要 tick BBO：

- 只订阅 `MarketDataKind::Bbo`，只解码 `titan.market.Bbo` 及必要的流状态/失效事件。
- 每个配置标的保留一个固定大小 `BboState`：bid/ask ticks、对应 top quantity lots、
  exchange/receive 时间戳、source epoch/sequence、有效状态。
- 验证价格大于零、数量非负、bid 不高于 ask、时间戳合理；任一项失败使该腿失效。
- 以 `price_tick` 转换价格，以 `quantity_lot × contract_multiplier` 精确换算基础币
  数量。执行数量仍使用整数 lot 和精确十进制；不能用 `f64` 换算订单数量。
- `Latest` QoS 可用于只关心最新报价投影的筛选 lane；若后续模型必须消费每个报价变化，
  使用有界 `ReliableOrdered`，并把积压/丢失作为健康故障处理。QoS 是分析语义的一部分，
  不是单纯性能开关。

BBO 可以给出最优买卖价及最优档可见数量，足以生成候选筛选结果；它不能证明更大订单的
VWAP、深度滑点或实际成交概率。BBO-only 候选不得标成已验证可成交收益，交易执行前仍
  需基于最新行情和风险规则复核。

### 5.2 加入深度的阶段

配置请求 `Depth` 时，继续复用 market event 的快照、增量、epoch 和失效语义；不在 CrossEx
重复实现第二套盘口序号校验。只对指定 universe 或初筛候选订阅深度，候选淘汰后释放深度
订阅。通过维护本地最小盘口视图计算指定 base quantity 的两腿 VWAP 与手续费/滑点估值。

深度订阅的候选准入、退出和订阅抖动需要设置稳定窗口与上限，不能在每次 BBO 微小变化时
反复订阅/撤销。当前阶段未实现该逻辑；配置包含 `depth` 会在启动前失败。

## 6. 候选组合和统计分析

### 6.1 增量索引

按 `economic_asset_key → 合格 instrument legs` 建立索引，再根据 `product_kind`、报价币及
配置过滤。若某经济资产有 `k` 个合格来源，可能组合数约为 `k × (k - 1) / 2`；行情更新
只需与该资产的其他有效来源比较，单次工作量约为 `O(k)`，不应每个 tick 遍历全 universe
做 `O(N²)` 笛卡尔扫描。

每个 pair/direction 保存独立状态，不把 LONG_SPREAD 与 SHORT_SPREAD 混为一个样本。报价
更新先维护原始两腿视图，再计算当前方向指标。跨腿报价最大时间偏差必须不超过配置的
`max_cross_leg_skew_ms`。

### 6.2 即时报价指标

对相同经济资产、同报价币且单位已证明可比的两腿 A/B，方向性顶层开仓毛价差为：

- 做多 A、做空 B：`B.bid - A.ask`；
- 做多 B、做空 A：`A.bid - B.ask`。

可输出参考中价归一化的 `gross_edge_bps`、两腿 top-of-book 可用基础币数量、腿间时间差、
两边报价年龄和质量状态。只按现价价差生成分析结果，不声称价差一定回归或一定盈利。

手续费、资金费、融资、资金币转换和风险缓冲与账户等级、执行方向及持有期限有关。首版
若没有可信的成本配置，只输出毛价差；可选成本模型必须带 `cost_model_version`，缺费率
或报价币换算依据时输出“成本未知”，不能默认为零成本。账户专属费率由后续决策/执行
路径复核，不在数据服务中访问账户。

### 6.3 滚动统计

统计指标在即时报价之上运行，不拥有下单阈值。首版建议实现有限且确定的指标：

- 以共同采样间隔生成价差样本，避免更新更快的交易所单方面主导样本数。
- 用固定容量环形缓冲保存有限 lookback 样本；另维护 rolling sum/sum-of-squares 或稳定
  在线方差，禁止每个 tick 重新扫描完整历史窗口。
- 输出样本数、窗口、均值、波动、标准化偏离值（若配置）和模型版本。
- 小于最小样本数、发生长时间缺行情、时间戳不单调、价差异常或服务刚重启时，结果为
  `WARMING` / `INVALID`，不发布可用候选。
- 统计值只作筛选/描述。均值回归、相关性或协整不是盈利保证；更复杂模型另行比较并
  验收，不能一开始引入通用模型插件层。

## 7. 数据质量、积压与失败语义

| 条件 | CrossEx 服务处理 |
| --- | --- |
| 行情源停止、失效事件、epoch 变化 | 使对应腿和依赖它的 pair 失效，撤回已有候选 |
| BBO 过期或两腿时间偏差超限 | 不更新为可用机会；输出失效/不可用状态 |
| 价格、数量、ABI schema 或 asset 路由不合法 | 丢弃该事件、增加分类计数并使对应视图失效；不得沿用旧有效报价冒充当前事实 |
| lane lagging / 队列积压超限 | 报告不健康并停止发布新的有效候选；恢复后重建当前报价和 warm-up |
| 配置来源、订阅类型或 instrument profile 不匹配 | 服务启动失败，回滚已建订阅 |
| 分析计算错误或样本状态损坏 | 只隔离受影响的 pair 或失败关闭服务，禁止输出旧的 `VALID` 状态 |
| 信号事件发布失败 | 记录健康故障；不能将未发布状态记为已发布，恢复后用完整当前快照重发 |

失效/撤回事件必须能被消费者区别于“暂无新机会”。服务不依赖“机会不再出现”来隐式撤销
先前发布的候选。

## 8. 信号/事件契约

CrossEx 服务向 EventEngine 发布只读分析事件，例如 `titan.crossex.Opportunity`（名称待
契约评审）。事件需有独立 schema 版本，注册在 EventEngine catalog，并通过服务身份受限
的 `EventPublisher` 发布。不要直接复用市场行情事件类型，也不向策略命令通道写数据。

最小 payload 字段建议：

| 字段 | 语义 |
| --- | --- |
| `opportunity_key` | 经济资产 + 两腿 asset/source + 方向的稳定身份 |
| `status` | `VALID`、`INVALIDATED`、`WARMING` 或 `COST_UNKNOWN` 等明确状态 |
| `economic_asset_key` / `product_kind` | universe 归属与可比类型 |
| 两腿 `source_key`、`asset_id` | 引用行情来源，不以 symbol 字符串代替身份 |
| `as_of_ns` / `valid_until_ns` | 结果时间与使用期限 |
| 两腿 event timestamp、source epoch/sequence | 可审计的行情水位与腿间时间差 |
| gross edge、top size、统计特征 | 数值及其单位/尺度 |
| `analysis_version` / `config_digest` / `cost_model_version` | 复现分析语义 |
| `quality_flags` / `reason_code` | 新鲜、warm-up、成本未知、断流等状态 |

机会键和事件序号用于去重与乱序检测。消费者仍必须校验有效期、配置身份和两腿行情水位；
数据服务事件是分析结果，不是交易许可或订单请求。

运行时需要为 CrossEx 服务分配只允许发布上述事件的 `EventPublisher`，并在事件目录中
注册 schema。当前骨架只有输入 lane，没有输出 publisher、输出事件类型或 catalog 注册，
这些应在实现事件契约的阶段加入。

## 9. 运行时、恢复和可观测性

CrossEx 服务由 `TradingRuntime` 拥有：启动在 MarketService source ready 后；健康检查检查
lane state、数据年龄、处理延迟和发布错误；关闭先撤销自身行情订阅并停止 worker，再让
MarketService 退出。配置缺失或 `enabled=false` 时不订阅任何额外行情。

首版实时 BBO、pair 视图和滚动缓冲放内存，不把全部行情写进服务数据库，不复制账户、订单
或持仓恢复状态。服务重启后重新订阅，所有标的经过新鲜数据和最小样本 warm-up 前都不产生
有效候选。若后续要求跨重启持续统计，先确定数据集身份、时序、水位和回放兼容性；可评估
复用 `collector` 录制/回放，但不能把 collector 文件格式直接当实时交易状态存储。

最低运行指标：

- 每 source/asset 最新接收时间、行情年龄、序号/epoch 和有效状态；
- lane admitted/dispatched/committed 水位、队列深度、lagging/fault 状态；
- 事件处理延迟、每秒事件数、候选 pair 数、有效候选数和失效原因分类计数；
- universe 配置摘要、market source 健康、当前 warm-up 状态；
- 机会发布成功/失败、重复抑制和消费者可观察水位。

机会事件中 `long_leg`、`short_leg`、`bbo_levels`、`quote_age_ms` 和 `watermarks` 均按多头腿、空头腿顺序排列；
方向切换时消费者不需要猜测数组对应的腿。公开 `OpportunityEventV1` 提供 V1 的严格 serde 合约，
每条 BBO 还携带精确的 tick、lot 与合约乘数单位；派生的 edge/size 统计值仅用于分析展示。发布端为 CrossEx
分配独立事件 source id，payload 的 `event_sequence` 与事件元数据的 source sequence 一致。
`config_digest` 不含运行时分配的 event source id，因此同一定义与参数跨重启保持相同配置身份。
`max_pairs_per_asset` 限制同一经济资产的无序跨来源组合数，
`max_total_pairs` 限制实际分配的有向 pair 状态数（每个组合两个方向）。组合生成过程中逐个执行 pair 和
样本单元预算校验，超限时在扩容状态数组前拒绝配置。行情 lane 不健康时只在健康状态转换时扫描并失效
全体 pair，避免健康监控线程在持续故障期间重复全量遍历。

不得在每个 BBO 上打结构化日志；热路径只更新计数器和固定状态，周期性汇总健康指标。

## 10. 性能与代码规模约束

- 复用 `EventEngine`、`MarketService`、market ABI、精确单位和既有 connector；不新增行情
  socket、broker、消息中间件或并行盘口重建器。
- 初始只订阅配置中的行情种类。BBO-only 时事件处理不解析深度、不分配组合列表、不查询
  服务 registry。
- 启动时预解析 universe、精确单位及 pair 索引；热路径按 `asset_id` O(1) 找状态，再只
  更新受影响的 pair。字符串规范化、配置解析和十进制转换不在每次事件回调进行。
- 发布失败的 pair 进入去重、有界的重试队列；健康监控按队列重试，不在每次周期扫描全部 pair。
- 使用预分配定长状态、环形窗口和有界 event lane；在启动时按标的/pair 数估算并拒绝超出
  配置内存预算的 universe，不让组合数量无界增长。
- 统计公式保持小而可审查；避免每事件临时 `Vec`、全市场排序、全窗口重算及过度泛型化。
- crate 只引入必要依赖，优先使用标准库与现有核心类型；不为基础均值/方差增加大型统计
  或 ndarray 依赖。分析模块不依赖 CLI、策略 runtime、账户服务和 connector 的具体实现。
- 全市场负载高于单 lane 能力时，先用测量确认瓶颈，再按 `economic_asset_key` 分片；同一
  经济资产的跨所腿固定进入同一分片，以保证 pair 状态单写入。不要先造通用线程池或无证据
  的多进程系统。

不得承诺绝对“没有 bug”。可靠性通过输入校验、明确失效语义、有界资源、精确单位、单写入
状态、可复现事件水位及分阶段故障验收来降低风险。

## 11. 分阶段实施和验收

| 阶段 | 交付 | 关键验收 |
| --- | --- | --- |
| A. 配置与 universe | 来源/品类/数据类型参数、跨所身份映射、严格启动校验 | 未知来源、重复 asset、缺身份、单位/币种冲突及不支持订阅均拒绝；默认关闭不改变旧配置 |
| B. BBO 状态层 | 仅 BBO 订阅、固定状态、事件校验、健康指标 | 快照前不产生候选；过期、失效、异常价格和腿间时差均不可用；启动失败无遗留订阅 |
| C. 增量候选扫描 | 方向价差、top size、受影响 pair 增量更新 | 与简单参考实现逐事件结果一致；单资产更新不遍历全 universe；组合数与内存受限 |
| D. 滚动统计 | 固定间隔样本、有限窗口、warm-up、稳定方差 | 乱序、重复、断流、重启和样本不足符合定义；长序列无窗口漂移 |
| E. Opportunity schema | 事件 catalog、受限 publisher、VALID/INVALIDATED 更新 | schema 正负例、重复/乱序/过期/失效事件的消费者行为明确；发布失败不伪报成功 |
| F. 性能与运营验收 | 代表性 universe 的吞吐、延迟、积压和内存预算 | 在编译服务器用可复现负载测 P50/P95/P99；容量结论只适用于该输入和配置，不外推为生产 SLA |

每阶段在 `titan-build` 执行与改动范围匹配的编译、格式、Clippy 和测试；不在本地做项目
构建。模拟或回放验证不等于实盘验收。上线实盘前仍需独立确认行情覆盖、交易所元数据、
风险预算和下游执行策略；本文不授予实盘启动或下单权限。

## 12. 实施决策

1. 把当前固定五类订阅改为配置选择；BBO-only 是首个数据配置。
2. 先建立明确的跨所 instrument identity/profile，复用既有 market binding 单位，不从
   symbol 文本推断经济资产。
3. 首版只做同品类、同报价币的顶层报价扫描，候选带质量和时效，不声称可成交净收益。
4. 在数据状态与候选扫描通过后，才增加统计窗口和输出机会事件；深度成本分析是后续可选
   输入配置，不是首版全量订阅。
5. 不另建独立进程、数据库或消息系统。容量数据证明进程内 service lane 不够时，再单独评审
   分片与进程隔离，并保持相同事件契约。

本方案复用 Titan 现有服务装配、市场连接器、EventEngine、行情事件和精确单位，新增代码
集中在 CrossEx crate 和必要的运行时配置/事件目录接线。它把可比性、数据有效性、候选
统计和订单执行分开，减少重复行情实现与账户/订单状态副本；性能与编译成本需通过阶段 F
的目标负载测量确认，不能用设计估算替代验证。

## 13. 关联资料

- [CrossEx 框架分析](arbitrage-with-crossex-framework-analysis.md)：原系统边界、执行模型与改造建议。
- [跨所品类、单位和数据方案](cross_exchange_mm_venue_pair_and_data.md)：现有交易所配对和行情录制边界。
- [市场标的与账户对象设计评审](market_symbol_and_account_object_design_review.md)：标的单位单一来源及身份语义。
- [工程记忆](memory/engineering.md)：EventEngine、策略、恢复、单位与验证约束。
