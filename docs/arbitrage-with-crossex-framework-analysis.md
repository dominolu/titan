# Arbitrage with CrossEx：现有框架技术分析

> 分析日期：2026-12-07｜范围：公开 main 分支文档及依赖清单｜性质：架构审阅，非逐行源码审计

## 1. 核心结论

项目定位是本地单用户资金费率交易终端，而不是通用自动化量化平台。其最重要的资产是可恢复的交易执行协议。策略发现、成交预估、交易执行和用户界面具有可辨识的边界，但不能据此认定所有模块都能直接独立部署。

本报告将原项目事实、设计声明与改造建议分开。由于运行环境无法解析 GitHub 域名，克隆失败，未取得完整源码、固定 commit SHA 或运行测试；不能给出代码级复用比例、安全认证或实际性能结论。

## 2. 业务模型与边界

原业务由两条 Boros 利率腿和两条跨所永续腿构成。Boros 锁定固定利率，永续腿用于抵消相应浮动资金费率。其收益仍受执行成本、基差、期限及对冲偏差影响。CrossEx 提供统一交易入口与抵押品机制，不等于跨所订单原子成交。

产品工作流是机会筛选、交易预览、人工确认、后台执行、持仓监控。后台自动对冲不等同于自动发现信号后自主开平仓。对于目标价差平台，需要新增持续运行的策略生命周期。

## 3. 技术栈与运行拓扑

| 层级 | 已核实技术 | 分析 |
|---|---|---|
| Runtime | Node.js >=22.13（package.json） | README 的较宽泛版本说明不能替代依赖约束 |
| 语言 | TypeScript 5.6、tsx | 开发效率高；不是低延迟保证 |
| API | Fastify 5、axios、gate-api 7.1.8 版本范围 | 统一交易客户端与 HTTP 服务 |
| 链上交互 | viem 2.21 版本范围 | Boros 相关签名能力，具体调用待审 |
| UI | React 18、Vite、Tailwind、React Query | 独立前端包 |
| 执行账本 | SQLite WAL（设计文档） | 本地持久化与恢复 |
| 测试 | Vitest、nock | 单元及服务端离线测试 |
| 包管理 | Yarn Classic 1.22.22 | 前后端分别安装 |

```mermaid
flowchart TD
  UI[React SPA] --> API[Fastify API]
  API --> Core[Domain Core]
  Core --> Estimate[Depth and Fee Estimation]
  Core --> Boros[Boros Opportunity and Trading]
  API --> Engine[Deal Execution Engine]
  Engine <--> DB[(SQLite Ledger)]
  Engine --> SDK[Gate CrossEx SDK]
  Estimate --> Venue[Venue Public HTTP APIs]
  SDK --> CX[CrossEx]
```

该图为依据公开文档整理的逻辑拓扑，不代表逐函数调用图。服务默认在本地 6688 端口提供 API 与构建后的 SPA；开发时 Vite 单独运行。

## 4. 目录与模块职责

以下路径来自仓库根目录及 README 开发者章节；未列出的内部文件不作猜测。

| 路径 | 职责 | 价差平台处理 |
|---|---|---|
| `src/core/clients.ts` | 客户端创建、认证及凭据替换 | 保留，封装 Broker |
| `src/core/orders.ts` | 合约规则、订单参数、参考价、数量、成交查询 | 保留并验证数量单位 |
| `src/core/numbers.ts` | 数量步长、价格精度、Symbol 解析 | 保留并测试边界 |
| `src/core/positions.ts` | 基础币种维度的敞口计算 | 扩展策略归属 |
| `src/core/actions.ts` | Action/Basket 契约、校验、统一数量 | 保留通用部分 |
| `src/core/estimate/` | 公共深度读取、成本估计 | 保留预估接口，替换实时数据源 |
| `src/core/preview.ts` | 交易预览 | 扩展双腿可成交价差 |
| `src/core/boros/` | 利率机会与 Boros 执行 | 隔离为可选策略 |
| `src/engine/` | Deal 执行及状态收敛 | 重点复用设计 |
| `src/server/` | API、缓存及交易意图入口 | 扩展自动化管理 |
| `web/` | 交易终端 | 保留通用交互 |
| `tests/` | 测试 | 扩展故障与并发测试 |
| `docs/` | 设计说明 | 更新架构契约 |
| `install.*`、`uninstall.*` | 本地安装卸载 | 按部署环境调整 |

## 5. 行情体系：不是全量 WS 引擎

README 描述的是各交易场所的公共深度读取与成交预估；执行设计明确将 WebSocket 排除在原设计范围之外。没有证据表明当前终端已经实现全市场实时订阅、本地 L2 重建或历史价差存储。由于未逐文件审阅，也不能排除后来加入的局部推送功能。

应区分三类数据：机会发现依赖 Boros 市场数据；交易预览使用公共订单簿；执行状态依赖交易接口对账。三者的时间一致性不应被默认假设。

| 需求 | 现有文档证据 | 改造需求 |
|---|---|---|
| 全市场 BBO | 未证实 | Symbol 枚举、批量订阅 |
| L2 增量维护 | 未证实 | 快照同步、序列校验、断线恢复 |
| VWAP | 有预估模块 | 对接本地深度 |
| 私有成交推送 | 原执行设计未采用 | 可用于加速对账 |
| 资金费率 | README 声明 CrossEx 未提供预报价 | 重新核对现行 API，不把平台能力与项目实现混淆 |

目标平台可先验证 CrossEx 公共 WS，再决定是否使用原生行情。需要对比同一事件的时间戳、到达延迟、推送频率、深度完整性与实际可执行性。不要把上一轮讨论中的频道名称或限频当成已通过测试的事实。

## 6. 交易抽象与数量语义

Action/Basket 适合做上层交易意图入口。预览时统一两腿数量，执行时应避免因为参考价变化而重新计算数量。参考价代理适用于粗略名义金额估计，不适合作为套利成交价。

建议统一 InstrumentId、base quantity、contract multiplier、lot size、tick size、quote currency 与 settlement currency。对冲比较必须在相同风险单位下进行；币本位、线性合约、USDT/USDC 不能仅凭基础币相同就认定风险完全一致。

## 7. 执行引擎：设计模型与正确性分析

设计文档将交易执行建模为持久化目标的反复收敛，而非一次性提交两笔订单。以下为基于该设计的分析与推导，尚未验证实现与文档完全一致。

### 7.1 状态与职责

| 对象 | 作用 |
|---|---|
| Pair/Deal | 目标数量、两腿、执行模式、限价与期限 |
| Order registry | 每次提交的唯一身份、预留数量、交易所状态 |
| Alert | 需要持续呈现的异常 |
| Projection | 从账本计算成交、剩余量、敞口及终态报告 |

Deal 是执行任务，不等于长期策略持仓。一个价差仓位可能由多个开仓、减仓和平仓 Deal 组成。

### 7.2 状态机

```mermaid
stateDiagram-v2
  [*] --> OPENING
  OPENING --> CONVERTING: 超时或人工转换
  OPENING --> STOPPING: 停止
  OPENING --> DONE: 目标完成
  CONVERTING --> DONE: 剩余量完成
  OPENING --> HALTED: 持续对冲失败
  CONVERTING --> HALTED: 持续对冲失败
  STOPPING --> HALTED: 持续对冲失败
  HALTED --> STOPPING: 人工恢复
  STOPPING --> DONE: 结算完成
```

订单状态设计为 PENDING、OPEN、CLOSED、DEAD。撤单请求与撤单完成必须分离；未知状态不能猜测为终态。HALTED 也不表示已经完全无风险。

### 7.3 数量预留模型

定义订单预留量 R：未确认或仍活动的订单按委托数量计入，已关闭订单按最终成交量计入，确定不存在的订单不计入。令 F 为累计成交量。

- 新开仓剩余量 = target - sum(R_A)
- 尚可发起的对冲量 = sum(F_A) - sum(R_B)
- 实际未对冲量 = sum(F_A) - sum(F_B)

最后两个指标不能混用。例如 A 成交 0.5 BTC，B 已成交 0.2 BTC，另有 0.3 BTC 未确认订单，则尚可发起的对冲量为 0，但真实裸露敞口仍为 0.3 BTC。此时重复下单可能导致过度对冲，完全不告警则会掩盖风险。

在同单位、成交量单调且不超过委托量的前提下，预留约束可推导出 B 成交不超过 A 成交，A 成交不超过目标量。这是有条件的正确性论证，而非交易所行为保证。

### 7.4 网络异常与崩溃恢复

| 场景 | 正确处理原则 |
|---|---|
| 提交前崩溃 | 不应产生未登记订单 |
| 提交后响应丢失 | 保留不确定状态，查询而非盲目重发 |
| 撤单期间发生部分成交 | 读取最终累计量再计算对冲 |
| 查询历史不完整 | 不得据此认定订单不存在 |
| 未知状态 | 冻结新增风险并告警 |
| 服务停机 | 恢复后对账；停机期间敞口仍存在 |

客户端订单 ID 主要解决可追踪性，不应被误解为交易所必然提供幂等保证。

### 7.5 执行延迟与并发

设计文档的约秒级轮询、全局每轮一次交易变更，降低了并发一致性难度，但限制吞吐。若每轮耗时 T，理论动作吞吐不超过 1/T；一笔双腿开仓至少需要两个交易变更动作，撤单重挂及平仓进一步消耗容量。真实周期还包含网络请求、数据库提交和调度等待。

例如 T=1 秒，理想上限约 60 次变更/分钟，不是 60 个完整套利回合。该数字仅为模型推导，不是实测。

## 8. 服务端、前端与安全边界

服务端文档描述 TTL 缓存、请求合并、429 时旧数据回退，以及 Deal 意图路由。旧数据可用于展示，但不能无条件用于自动交易。应为报价增加 age、source、validity 字段。

前端适合保留订单票据、确认预览、余额与持仓监控；四腿利率卡片改为双腿价差卡片。浏览器关闭不应终止后台任务。

现有部署面向本机，凭据在本地配置文件，API 具有本地访问限制与 token 机制（README 声明）。这不是多租户权限体系。若部署到 Ubuntu 服务器，建议保持 loopback 并通过 SSH 隧道访问；如对外提供服务，必须独立设计身份验证、授权、凭据隔离、审计和租户数据隔离。禁止提现权限仍不能防止错误交易损失。

## 9. 测试与工程管理

依赖清单提供 `yarn test`、`yarn test:web`、`yarn verify`。设计文档提出确定性模拟及故障注入；本次未执行测试，不报告通过率。

建议补充以下验收：

| 测试 | 验收条件 |
|---|---|
| 部分成交、重复事件 | 不重复对冲 |
| 提交成功但超时 | 能找到原订单，不盲目重发 |
| 撤单与成交竞争 | 最终成交量准确 |
| 重启与断网 | 状态恢复且裸露敞口可见 |
| 多 Deal 并发 | 共享保证金不超额预留 |
| 行情断序 | 停止基于无效深度开仓 |
| 限频与拥塞 | 对冲和撤单具有资源优先级 |
| 精度与合约乘数 | 双腿风险数量正确 |

项目使用 dev 汇集变更、main 发布的流程（CLAUDE.md）。改造应固定上游 SHA，保留 MIT 版权及许可说明，并独立维护变更。

## 10. 跨所价差平台改造方案（建议，非现有功能）

```mermaid
flowchart TD
  WS[CrossEx WS or Native WS] --> MD[Market Data Engine]
  MD --> Spread[Spread Engine]
  Spread --> Strategy[Independent Strategies]
  Strategy --> Risk[Risk and Capital Reservation]
  Risk --> Exec[Deal Actors]
  Exec --> Broker[CrossEx Broker]
  Broker --> Exec
  Exec <--> Ledger[(Durable Ledger)]
  Exec --> Position[Pair Position Manager]
```

### 10.1 行情与价差

建议全市场 BBO 扫描，候选标的再订阅 L2；若实测资源足够，也可常驻全部所需 L2。按基础资产建立可比较合约索引。每次更新仅重算受影响组合，不必遍历全市场。

A 做多、B 做空时，开仓绝对价差为 Bid_B - Ask_A，平仓成本价差为 Ask_B - Bid_A。等基础数量 q 下，毛收益为 q × (开仓价差 - 平仓价差)，再扣四笔手续费、资金费率净成本及其他成本。大单使用相应方向的 VWAP。价差扩大可能造成亏损，不保证回归。

### 10.2 策略与执行解耦

固定阈值、统计回归、Maker-Taker 等策略独立产生交易意图。执行器不决定统计信号；但必须校验报价时效、价格边界及风险许可。Maker 超时不能无条件转 Taker 开仓；已成交敞口的处理则应遵循独立风险规则。

### 10.3 并发升级

保留每个 Deal 的单写入语义，将全局串行改为按 Deal 串行、跨 Deal 并发。共享保证金、同一净仓位及 API 限频仍需全局协调。私有 WS 加速成交发现，REST 作为恢复与核验渠道；不能仅靠事件到达顺序维护账本。

### 10.4 持仓与资金管理

新增 PairPosition、StrategyInstance、CapitalReservation、MarketSnapshot 等逻辑对象（建议名称，不是现有文件）。区分执行完成与策略平仓；按成交归属计算收益，处理资金费率、外部手工订单、ADL、强平与共享仓位归属。

## 11. 改造决策表

| 模块 | 建议 | 原因 |
|---|---|---|
| CrossEx SDK | 保留 | 减少交易协议适配 |
| 订单规则及数量工具 | 保留并测试 | 通用交易能力 |
| 交易意图及预览 | 扩展 | 加入价差边界 |
| SQLite 账本协议 | 保留设计 | 可恢复性优先 |
| 全局轮询执行 | 重构驱动 | 降低对冲等待及队头阻塞 |
| 实时行情 | 新建或接入已有引擎 | 原项目未证实具备 |
| Boros | 隔离 | 不让利率策略污染价差策略 |
| 风控与资金分配 | 新增或扩展 | 多策略共享抵押品 |
| UI | 改造 | 保留通用交易管理 |

如果已有成熟 Broker 与 L2 模块，应比较直接复用现有基础设施与 Fork 的维护成本。无需为了使用 CrossEx 而替换全部现有量化架构。

## 12. 下一步源码审阅清单

优先固定 commit 并检查 `src/engine/` 的实际状态机、事务边界、异常分类、历史查询覆盖证明、轮询调度与测试。随后检查 `src/core/estimate/` 的 HTTP/WS 调用、缓存与超时，核对 `src/server/` 的交易路由是否存在绕过执行账本的路径，最后审查前端依赖和部署脚本。

实际验收指标应包括：下单 RTT P50/P95/P99、成交到对冲延迟、裸露敞口持续时间、最大稳定并发 Deal、WS 缺口率、REST 限频、四腿往返成本（双腿开平仓共四笔）、保证金实际抵扣。未测试前不指定生产容量或盈利承诺。

## 13. 参考资料与证据边界

- [S1 仓库及 README](https://github.com/pendle-finance/arbitrage-with-crossex)：业务、目录、部署、数据源及模块说明。
- [S2 MAKER-HEDGE.md](https://github.com/pendle-finance/arbitrage-with-crossex/blob/main/docs/MAKER-HEDGE.md)：执行设计；第 7 节以此为背景进行分析，非源码验证。
- [S3 package.json](https://github.com/pendle-finance/arbitrage-with-crossex/blob/main/package.json)：依赖及脚本。
- [S4 CLAUDE.md](https://github.com/pendle-finance/arbitrage-with-crossex/blob/main/CLAUDE.md)：开发原则与发布流程。
- [S5 CrossEx REST](https://www.gate.com/docs/developers/crossex/en/) 与 [WS](https://www.gate.com/docs/developers/crossex/ws/en/)：后续接口核验入口，本次未实测。

最终判断：适合作为跨所交易执行及本地终端的参考基础，不宜未经验证直接当作全市场自动套利平台投入生产。本文的目标架构、测试指标与模块拆分均为分析建议，尚未修改上游代码。
