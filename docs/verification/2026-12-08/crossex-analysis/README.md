# CrossEx 数据分析服务验证

- 日期：2026-12-08
- 目标：`titan-build` 非实盘构建服务器
- 代码来源：本机工作树经仓库同步脚本传输；同步清单记录基线 revision `27ababc3`、工作树 `dirty`。

## 验证结果

- `cargo test -p titan-crossex-service -p connector --all-targets --all-features`：451 passed、0 failed、14 ignored（17 个测试二进制）。
- `cargo test -p titan-cli --all-features crossex_universe_parses_from_application_toml_and_defaults_closed`：1 passed。
- `cargo clippy -p titan-crossex-service -p titan-cli -p connector --all-targets --all-features -- -D warnings`：通过。
- 所有命令通过仓库 `scripts/verify.sh` 在 `titan-build` 执行；测试前同步了本机工作树。

## 限制

构建服务器没有可用的 Numba/llvmlite。定向测试通过 `TITAN_ALLOW_PYTHON_WITHOUT_NUMBA=1` 跳过验证脚本的 Python 预检；CrossEx、connector 测试及 CLI TOML 配置用例通过。完整 `titan-cli` 测试套件和需要 Numba 的策略编译测试未运行。

构建目录缺少 `.git` 元数据；同步清单可追溯基线 revision 和本轮脏工作树，但远端 Git 状态不可用。没有进行实盘连接或交易验证。

## 后续复验（2026-12-09）

- 代码来源：构建服务器同步清单记录基线 revision `27ababc3`、工作树 `dirty`；验证前再次同步了本机工作树。构建目录仍无 `.git` 元数据。
- 构建环境：按 `python/titan-strategy-sdk/pyproject.toml` 创建隔离解释器环境，Numba 0.67.0、llvmlite 0.49.0、NumPy 2.2.6 均可导入；`scripts/verify.sh` 自动选用该环境。
- `scripts/verify.sh cargo check --workspace --all-targets --all-features`：通过。
- `scripts/verify.sh cargo test --workspace --all-targets --all-features`：退出码 0，完整工作区测试通过；保留仓库已有的 ignored 测试状态。
- 本次仍为构建服务器上的非实盘验证；未连接真实账户或提交交易。此前 2026-12-08 的定向验证与当时环境限制保留为历史记录，不代表本次结果。
