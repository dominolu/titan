# Rust 构建性能与磁盘占用治理方案

> 状态：设计中（未实施）。本文件只记录测绘结论与选定方案，不含验证结论。
> 验证必须按 [构建服务器验证入口](build_verification_workflow.md) 在 `titan-build` 上执行后补记。

## 1. 问题陈述

- `target/` 占 **36 G**，磁盘剩余 87 G / 926 G（91% 已用）。
- 日常构建慢，编辑-构建反馈周期不足以支撑迭代。

## 2. 测绘结论

### 2.1 磁盘构成

| 路径 | 体积 | 说明 |
|---|---|---|
| `target/debug/incremental` | **19 G** | 占总体积一半以上，异常的偏高 |
| `target/debug/deps` | 18 G | 正常产物 |
| `target/debug/build` | 216 M | |
| `target/debug/.fingerprint` | 42 M | |
| `target/release` | 1.2 G | |
| `~/.cargo/registry` | 584 M | 正常 |

`incremental/` 达到 deps 的 105%，远超常见的 10–30% 区间，说明增量会话在长期累积而从未回收
（Cargo 没有增量目录的自动回收机制）。该目录同时是构建启动阶段变慢的来源：巨量小文件拖慢
APFS 元数据操作。

### 2.2 profile 现状

```toml
[profile.dev]
debug = true          # 完整 DWARF，体积与链接耗时的主要来源
incremental = true    # 对应 19 G 增量目录
codegen-units = 256
debug-assertions = false
overflow-checks = true

[profile.release]
lto = true
codegen-units = 1
panic = "abort"
```

### 2.3 依赖结构与真实形态

反向依赖扇入（manifest 数）：

| crate | 被依赖 manifest 数 |
|---|---|
| `titan-domain-types` | 25 |
| `titan-core-types` | 21 |
| `titan-event-engine` | 18 |
| `titan-market-service` | 16 |
| `titan-persistence` | 12 |
| `titan-account-service` | 12 |
| `titan-strategy-runtime` | 12 |
| `titan-l2-book` | 3 |

近 200 次提交的改动热点：

| 路径 | 变更次数 |
|---|---|
| `connector` | 633 |
| `crates/titan-cli` | 259 |
| `hftbacktest` | 249 |
| `crates/titan-strategy-runtime` | 206 |
| `collector` | 125 |
| `crates/titan-event-engine` | 105 |

**`hftbacktest` 是实际改动热点之一（第 3 位），不是稳定的第三方依赖。**
它目前位于 workspace 内、以 path 依赖方式引入，因此在全 workspace 构建中与所有 `titan-*`
crate 同属一个解析单元与同一个 `target/`。

### 2.4 关键的结构性问题：双向依赖

`hftbacktest/Cargo.toml` 的依赖声明：

```toml
titan-domain-types    = { path = "../crates/titan-domain-types" }
titan-persistence     = { path = "../crates/titan-persistence" }
titan-strategy-runtime = { path = "../crates/titan-strategy-runtime" }
```

实际使用位置：
- `hftbacktest/src/types.rs` — `pub use titan_domain_types::{...}` 类型重导出，
  以及 `NpyDTyped::read_parquet` 中调用 `titan_persistence::columnar::scan_market`。
- `hftbacktest/src/backtest/mod.rs` — `RunRecorder`、`FactScope`、`scan_facts`。
- `hftbacktest/src/backtest/strategy.rs` — `pub use titan_strategy_runtime::{...}`。

同时 `collector/Cargo.toml` 又依赖 `hftbacktest`：

```toml
hftbacktest = { path = "../hftbacktest", default-features = false, features = ["backtest"] }
```

即 `hftbacktest → titan-strategy-runtime → ... → hftbacktest` 构成环。
这才是「改一行要等很久」的结构性原因：不存在任何能割开的编译单元边界。
其余部分都在共享这个环的编译结果。

### 2.5 已经做过的一半解耦

`connector/Cargo.toml` 中：

```toml
# hftbacktest is no longer a connector dependency: the order, side, value and error types now
# live in titan-domain-types, and the market data path never needed the backtest engine.
```

对应的 commit 是 `29711401 feat(collector): 录制改用 connector 的行情流 (#33)`。
改动最频繁的 crate（633 次）**已经脱离** hftbacktest。

### 2.6 工具现状

- `sccache`：未安装。
- `cargo-nextest`：未安装。
- 链接器：`ld64.lld` / `mold` / `zld` 均未安装，使用系统 `ld`。
- 工具链：1.94.1，`profile = "minimal"`。

### 2.7 运行时依赖包特性

`ccxt` 等「全交易所」类 crate 若进入依赖树，默认 features 会显著放大编译量。
（本仓库当前未引入 ccxt，此处仅作后续接入时的约束记录。）

## 3. 方案

### 3.1 判定：秒级构建不可达，改为分层目标

在当前双向依赖结构下，任何配置优化都无法达到「秒级构建可运行二进制」。目标改为：

| 场景 | 目标 | 手段 |
|---|---|---|
| 编辑后找错 | 1–3 s | `cargo check -p <crate>` |
| 单 crate 单测 | 10 s 量级 | `cargo nextest run -p <crate>` |
| 全量非实盘验证 | 分钟级、可预测 | `titan-build` + `sccache` + 全关增量 |

### 3.2 第一步：磁盘与 profile（低风险，立即可做）

```toml
[profile.dev]
debug = 1              # 由 true 降低，backtrace 仍可用
incremental = false    # 按用户决定：完全关闭
codegen-units = 256
debug-assertions = false
overflow-checks = true

[profile.test]
incremental = false    # 同步关闭，避免测试 profile 重新累积增量目录
```

一次性清理：删除 `target/debug/incremental`（预期回收约 19 G）。

> 取舍已确认：接受「改一行约 15–20 s 重编」，换取体积与构建时间的可预测性。
> 依赖部分由 3.3 的 `sccache` 兜底，避免每次清理后重编全部依赖。

### 3.3 第二步：编译缓存

- 安装并按需启用 `sccache`。依赖产物跨 target 目录、worktree、CI 复用，
  使「清理 `target/`」不再等价于「重编半小时依赖」。
- 注意：`sccache` 对 crate 自身源码的增量效果有限，主要收益在依赖层。
  需在 `titan-build` 上实测命中率后再决定是否作为默认路径。

### 3.4 第三步：链接器

`.cargo/config.toml` 中 aarch64-apple-darwin 目标改用 lld：

```toml
[target.aarch64-apple-darwin]
linker = "clang"
rustflags = [
  "-C", "link-arg=-fuse-ld=lld",
  # 保留既有 ldflags
  "-C", "link-arg=-undefined",
  "-C", "link-arg=dynamic_lookup",
  "-C", "link-arg=-Wl,-rpath,@executable_path",
]
```

关闭增量后瓶颈会从 rustc 转向链接，此项收益随之放大。

### 3.5 第四步：解开 hftbacktest 双向依赖（结构性，需评审）

这是唯一能改变「改一行等多久」数量级的动作，也是本方案真正的主体。

**目标**：消除 `hftbacktest ↔ titan-*` 的环，使 `hftbacktest` 不再处于编译关键路径。

按使用位置逐个处理：

| 现有依赖 | 使用点 | 处理方向 |
|---|---|---|
| `titan-domain-types` | `types.rs` 的 `pub use` 重导出 | 这些类型本来就已迁到 `titan-domain-types`（见 `connector` 的注释）。应把重导出改为由调用方直接依赖 `titan-domain-types`，`hftbacktest` 自身移除该依赖 |
| `titan-persistence` | `types.rs` 的 `NpyDTyped::read_parquet`、`backtest/mod.rs` 的 `RunRecorder`/`FactScope` | 审计/持久化属于平台层能力，不应下沉进回测引擎。应改为由调用方注入读写能力（trait 或回调），`hftbacktest` 不依赖具体 `titan-persistence` 实现 |
| `titan-strategy-runtime` | `backtest/strategy.rs` 的 `pub use` 重导出 | 该项使回测引擎反向依赖运行时。应改为由 `titan-strategy-runtime` 依赖 `hftbacktest`，方向反转 |

**验收标准**（实施后须全部成立）：
1. `hftbacktest/Cargo.toml` 不再出现任何 `path = "../crates/..."` 依赖。
2. `cargo tree -p hftbacktest` 不含任何 `titan-*` crate。
3. `cargo build -p collector` 与 `cargo build -p titan-cli` 均通过（在 `titan-build` 上）。
4. 回测与审计功能行为不变，`docs/memory/engineering.md` 中相关边界说明同步更新。

**放弃的方案**：
- `cargo workspace-hack`：只能减少依赖重复下载与元数据重复计算，无法消除本仓库的环，
  收益与工作量不匹配。
- 拆成独立仓库 / 走 git 或 registry 依赖：会将 `hftbacktest` 变回第三方依赖，
  但它当前是改动热点（249 次），独立化会让你们的修改必须走版本发布，与现状冲突。
  仅当 3.5 的方向反转完成后仍有必要，再行评估。
- **新增 crate 做编译单元隔离**：违反 [可复用工程经验](../memory/engineering.md) 第 13 节
  「不为每项功能拆服务或 crate」的已确认约束，见第 5 节。

### 3.6 明确不采用

- **cranelift 代码生成后端**：可在 dev profile 提速 2–3×，但生成质量与数值语义存在差异。
  本项目涉及撮合、L2 book、账户一致性与真实资金，「以正确性换速度」不可接受。

### 3.7 本地与服务器分工

按 `AGENTS.md`：

- 本地：仅编写、审查代码与文档。
- `titan-build`：全部编译、格式检查、静态检查、单元测试与非实盘集成测试，经 `scripts/verify.sh`。
- 实盘服务器：仅部署已验证产物并做受控实盘验证。

`verify.sh` 上的增量设置：服务器每次跑完整验证，增量无价值却占用大量空间，应设
`CARGO_INCREMENTAL=0`（与 3.2 的 manifest 设置一致，双保险）。

## 4. 实施顺序与验证

| 步骤 | 改动 | 验证 | 状态 |
|---|---|---|---|
| 1 | 清理 `target/debug/incremental` | 记录回收体积 | 未开始 |
| 2 | `[profile.dev]`/`[profile.test]` 关闭增量、`debug = 1` | `titan-build` 上 `scripts/verify.sh cargo build --workspace --all-targets` | 未开始 |
| 3 | 安装 `sccache` 并实测命中率 | 连续两次全量构建对比 | 未开始 |
| 4 | 接入 lld 链接器 | 同上，单独对比链接耗时 | 未开始 |
| 5 | 解开 `hftbacktest` 双向依赖 | 见 3.5 验收标准 | 未开始 |

每一步须单独记录基线数据（构建耗时、`target/` 体积），禁止把多个改动合并后统一声称达标。
历史测试结果不能作为新修改已通过验证的证明。

## 5. 与既有设计边界的冲突（必须先解决）

核对 [可复用工程经验](../memory/engineering.md) 第 13 节后发现，3.5 提出的「拆 crate / 反转依赖」
与一条**已确认的设计约束**直接冲突：

> 「按接入展示、管理应用、节点执行、现有业务引擎划分逻辑边界，先采用一个管理服务和每节点一个
> 执行进程，**不为每项功能拆服务或 crate**。」

因此 3.5 不能作为「编译提速」的顺带结果推进。需要明确区分两件事：

1. **消除环** — 把 `hftbacktest` 对 `titan-persistence` / `titan-strategy-runtime` 的依赖去掉，
   让依赖方向单向。这是结构正确性问题（回测引擎不应反向依赖运行时与持久化实现），
   且**不需要新增 crate**：改为由调用方注入能力、或把重导出交给调用方自行依赖。
   这不违反上述约束。
2. **拆 crate** — 增加新的编译单元来隔离变更。这**会**触碰上述约束，需单独评审，
   不能默认采用。

结论：本方案只推进第 1 项（消除环），明确**不做**拆 crate。
若消除环之后仍无法达到目标构建时间，再就「是否为此破例拆 crate」单独提出，
并给出与第 13 节约束的对照论证。
