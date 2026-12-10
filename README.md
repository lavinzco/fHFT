# fHFT — BULK 主网 US500-USD 高频纯被动做市仓库

本仓库聚焦于 **主线 A（`bulk-us500-mm`）**：部署于 AWS 东京（`ap-northeast-1`）节点的 BULK 主网 `US500-USD` 纯被动 ALO 做市引擎，以及配套的日报归因、离线 Lead-Lag 标定脚本与共享基础库。

## 一、目录结构与资产边界

```text
fHFT/
├── Cargo.toml                     # 根 Workspace（管理 crates/*，通过 exclude 隔离 bulk-us500-mm 依赖锁）
├── bulk-us500-mm/                 # 【核心主线 A】BULK 主网 US500-USD 纯被动 ALO 做市（独立 Cargo.lock）
├── crates/
│   ├── core-signals/              # 共享因果信号与 Markout 基础库
│   ├── bulk-mm/                   # 【冻结】BULK 加密微网格 Shadow
│   └── bulk-probe/                # 【冻结】BULK 探针工具
└── scripts/
    ├── daily_review.py            # BulkHFT 每日实盘复盘、时段拆解与 Phase 1 8 维微观归因脚本
    └── us500_lead_lag_offline.py  # US500 (BULK + Lighter) 双录离线异步核交叉相关 Lead-Lag 定标脚本
```

## 二、编译与测试命令

```bash
# 1. 主线 A (bulk-us500-mm) 独立单测与发布构建
cargo +stable test --manifest-path bulk-us500-mm/Cargo.toml
cargo +stable build --release --manifest-path bulk-us500-mm/Cargo.toml

# 2. 根 Workspace 共享库与工具单测
cargo +stable test --workspace

# 3. 日报归因与离线双录 Lead-Lag 脚本自检
python3 scripts/daily_review.py --self-test
python3 scripts/us500_lead_lag_offline.py --self-test
```

## 三、不可触碰安全红线

1. **东京现网 `BulkHFT` 两套树隔离**：向东京生产机同步 `bulk-us500-mm` 业务源码时，**严禁 `git pull / checkout / reset --hard`**，严禁覆盖现网 `src/execution/signer.rs`（SHA-256 必须保持 `ffa48c81...`）与 `bulk-keychain = "=0.1.34"`。
2. **核心风控与被动做市约束不可放宽**：保持 `allow_improve_bbo_in_normal = false`、总写单限频 `<= 4.0 actions/s`、`hourly_loss_limit_usd = 10.0`、`daily_loss_limit_usd = 20.0`、`max_plausible_notional_to_equity_ratio = 5.0`。
