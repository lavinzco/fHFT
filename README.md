# fHFT — 量化高频双主线统一仓库（BulkHFT + PERPHFT）

本仓库整合了原 `BulkHFT` 与 `PERPHFT` 的完整提交历史与代码树，统一管理共享 AWS 东京（`ap-northeast-1`）节点与 Lighter 基建的两条独立高频执行主线。

## 一、目录结构与资产边界

```text
fHFT/
├── Cargo.toml                     # 根 Workspace（管理 crates/*，通过 exclude 隔离 bulk-us500-mm 依赖锁）
├── crates/
│   ├── entropy-sniper/            # 【主线 B】Entropy (dex="io") 波动率 Taker 狙击 + Lighter FFI 0ms IOC 对冲
│   │   ├── src/sniper/            # Step 3 全 Rust 实盘模块（strategy / hl_exec / lighter_exec）
│   │   ├── src/bin/live_sniper.rs # 实盘入口（含 --check-lighter-abi / --probe-meta-only / --probe-fee-once）
│   │   └── src/bin/shadow_runner.rs # Step 2 Shadow 基线（冻结禁改）
│   ├── core-signals/              # 共享因果信号与 Markout 基础库
│   ├── bulk-mm/                   # 【冻结】BULK 加密微网格 Shadow
│   └── bulk-probe/                # 【冻结】BULK 探针工具
├── bulk-us500-mm/                 # 【主线 A】BULK 主网 US500-USD 纯被动 ALO 做市（独立 Cargo.lock）
└── scripts/
    └── us500_lead_lag_offline.py  # US500 (BULK + Lighter) 双录离线异步核交叉相关 Lead-Lag 定标脚本
```

## 二、编译与测试命令

```bash
# 1. 主线 B 及根 Workspace 全量单测与实盘二进制构建
cargo +stable test --workspace
cargo +stable build --release -p entropy-sniper --bin live_sniper

# 2. 主线 A (bulk-us500-mm) 独立单测与构建
cargo +stable test --manifest-path bulk-us500-mm/Cargo.toml
cargo +stable build --release --manifest-path bulk-us500-mm/Cargo.toml

# 3. 离线双录 Lead-Lag 脚本因果自检
python3 scripts/us500_lead_lag_offline.py --self-test
```

## 三、不可触碰安全红线

1. **默认 `DRY_RUN=true`**：`live_sniper` 必须同时满足 `DRY_RUN=false`、`LIVE_TRADING_ARMED=I_ACCEPT_LIVE_RISK` 与 `--confirm-live` 双重授权才允许发单；密钥仅从进程环境变量读取。
2. **首单验费门槛**：`live_sniper` 上实盘前必须在东京2依次通过 `--check-lighter-abi` 与 `--probe-fee-once`（确认 `realized_fee_bps <= 1.5 bps` Growth Mode 档位）。
3. **东京现网 `BulkHFT` 两套树隔离**：向东京生产机同步 `bulk-us500-mm` 业务源码时，**严禁 `git pull / checkout / reset --hard`**，严禁覆盖现网 `src/execution/signer.rs`（SHA-256 必须保持 `ffa48c81...`）与 `bulk-keychain = "=0.1.34"`，且严禁放宽任何冻结风控阈值。
