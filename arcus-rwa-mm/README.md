# arcus-rwa-mm (Stage 1: Signer + Dry-Run + Probe-RTT)

Arcus RWA 美股永续做市（300u 沙盒 Rust 实盘测试版）阶段 1 独立工程，与东京主机上现有的 `run_path1.py` 和 `bulk-us500-mm` 完全隔离。

## 快速开始

```bash
# 1. 解压并进入独立目录
unzip arcus-rwa-mm.zip
cd arcus-rwa-mm

# 2. 运行 Scheme 1 / Scheme 2 规范 JSON 签名单元测试
cargo test

# 3. 零写操作干跑（校验 /v1/time、/v1/markets、/v1/rateLimit 与密钥一致性）
cargo run --release -- --env testnet --dry-run

# 4. 导入测试网凭据并执行 --probe-rtt（默认 --env testnet，切主网须显式传 --env mainnet --confirm-mainnet）
export ARCUS_ADDRESS="0x..."
export ARCUS_ACCOUNT_INDEX="0"
export ARCUS_API_KEY="..."
export ARCUS_API_SECRET="..."

cargo run --release -- --env testnet --probe-rtt --probe-symbol CRCL-USD
```

## 常用参数

- `--probe-symbol BTC-USD`：若测试网暂未上线 `CRCL-USD`，可切至 `BTC-USD` 先验通私有 WS 链路。
- `--probe-cancel-by-order-id`：切换按 `orderId` 撤单（默认按 `clientId` 撤单以验证 `kind: "clientId"`）。
- `--skip-schedule-cancel`：跳过死人开关武装/解除闭环测试。
- 原始 WS 收发帧全量落盘在 `logs/probe_raw_<env>.jsonl`，便于核对真实回包 Schema。
