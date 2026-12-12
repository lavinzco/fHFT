# fHFT — 高频纯被动做市仓库（BULK US500 + Arcus RWA）

本仓库包含两条彼此独立的高频纯被动 ALO 做市主线（均部署于 AWS 东京 `ap-northeast-1` 节点，各自保留独立 `Cargo.lock` 与部署边界）：
- **主线 A（`bulk-us500-mm`）**：BULK 主网 `US500-USD` 纯被动 ALO 做市引擎，以及配套日报归因、离线 Lead-Lag 标定脚本与共享基础库。
- **主线 B（`arcus-rwa-mm`）**：Arcus RWA 美股永续（0 bps Maker / 2.25 bps Taker）严格 ALO 被动做市引擎，叠加同城 BULK 低延迟行情作为外部快锚提前撤单避毒流（含 `config/weekend_100u.toml` 与 `config/sandbox_300u.toml` 双档风控配置）。

## 一、目录结构与资产边界

```text
fHFT/
├── Cargo.toml                     # 根 Workspace（管理 crates/*，通过 exclude 隔离 bulk-us500-mm 与 arcus-rwa-mm 依赖锁）
├── bulk-us500-mm/                 # 【核心主线 A】BULK 主网 US500-USD 纯被动 ALO 做市（独立 Cargo.lock）
├── arcus-rwa-mm/                  # 【核心主线 B】Arcus RWA 美股永续 ALO 做市 + BULK 外部快锚（独立 Cargo.lock）
├── crates/
│   ├── core-signals/              # 共享因果信号与 Markout 基础库
│   ├── bulk-mm/                   # 【冻结】BULK 加密微网格 Shadow
│   └── bulk-probe/                # 【冻结】BULK 探针工具
└── scripts/
    ├── arcus_review.py            # Arcus RWA MM 实盘双账本、Markout 好/毒单拆解与 100u->300u 门禁复盘脚本
    ├── daily_review.py            # BulkHFT 每日实盘复盘、时段拆解与 Phase 1 8 维微观归因脚本
    ├── probe_lighter_tokyo.py     # 东京节点到 Lighter 主网 WS 盘口单向延迟只读测速探针（零依赖）
    ├── probe_qfex_tokyo.py        # 东京节点到 QFEX 主网 Trade/MDS 网关 30s 只读测速与 500ms Speed Bump 余量探针
    └── us500_lead_lag_offline.py  # US500 (BULK + Lighter) 双录离线异步核交叉相关 Lead-Lag 定标脚本
```

## 二、编译与测试命令

```bash
# 1. 主线 A (bulk-us500-mm) 独立单测与发布构建
cargo +stable test --manifest-path bulk-us500-mm/Cargo.toml
cargo +stable build --release --manifest-path bulk-us500-mm/Cargo.toml

# 2. 主线 B (arcus-rwa-mm) 独立单测与发布构建
cargo test --manifest-path arcus-rwa-mm/Cargo.toml
cargo build --release --manifest-path arcus-rwa-mm/Cargo.toml

# 3. 根 Workspace 共享库与工具单测
cargo +stable test --workspace

# 4. 日报归因与离线双录 Lead-Lag 脚本自检
python3 scripts/arcus_review.py --self-test
python3 scripts/daily_review.py --self-test
python3 scripts/us500_lead_lag_offline.py --self-test
```

## 三、不可触碰安全红线

1. **东京现网 `BulkHFT` 两套树隔离**：向东京生产机同步 `bulk-us500-mm` 业务源码时，**严禁 `git pull / checkout / reset --hard`**，严禁覆盖现网 `src/execution/signer.rs`（SHA-256 必须保持 `ffa48c81...`）与 `bulk-keychain = "=0.1.34"`。
2. **核心风控与被动做市约束不可放宽**：
   - `bulk-us500-mm`：保持 `allow_improve_bbo_in_normal = false`、总写单限频 `<= 4.0 actions/s`、`hourly_loss_limit_usd = 10.0`、`daily_loss_limit_usd = 20.0`、`max_plausible_notional_to_equity_ratio = 5.0`。
   - `arcus-rwa-mm`：严格 Post-Only (`ALO`)，主网实盘启动必须显式双开关 `--env mainnet --confirm-mainnet` 且经用户确认；`scheduleCancel` 维持 60s TTL / 20s 续期；常规循环严禁调用 `cancelAllOrders`（仅留给账户硬止损）；严禁提交任何私钥、`.env` 或真实账户凭据。
