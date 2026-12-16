# DEXTool 双场所公开逐笔成交录制器

这是现有 DEXTool 工程的独立配套服务，依赖主项目的 recorder.adapters.lighter、recorder.adapters.qfex 及 .venv。使用公开 WebSocket，不读取账户凭证，没有下单接口。仅在服务启动时取两个适配器返回的标准化标的交集，后续新增品种需重启此服务刷新。相同简称不保证合约和计价币种相同。

## 在 VPS 检查
在 /root/dextool 执行以下命令。

    systemctl status dextool-trades --no-pager
    journalctl -u dextool-trades -n 20 --no-pager
    .venv/bin/python -B .trades_upgrade_v1/check_trades.py
    cat data/trades/_state/health.json

健康文件通常每 30 秒刷新。confirmed 是已确认订阅数，live、snapshot、rejected、duplicates、written 等是本进程计数，未出现的累计项视为零。检查脚本回读最近 120 个分片。低成交时段可能多轮没有成交，订阅成功不代表一定有数据。只停止此录制服务可执行 systemctl stop dextool-trades，取消开机启动用 systemctl disable dextool-trades。不会停止原有 Book 或 Stats。

## 存储与回放
- data/trades/dt=YYYY-MM-DD/hr=HH/trades_*.parquet 按 local_ts_ns 的 UTC 日期小时分区。用精确 glob 选择文件。data/trades/_state 保存健康快照和 SQLite 去重、待写状态，不属于行情文件。
- local_ts_ns 是录制进程读取 WebSocket 帧时的 Unix 纳秒，exch_ts_ns 是交易所事件时间。QFEX 的 UTC 字符串保留小数纳秒，Lighter 毫秒时间戳乘一百万。批量成交共享接收时间，frame_index 和 session 标记帧内顺序与连接。nonce 或 sequence 为原始消息字段，不能默认每个标的连续。
- exch、symbol 可关联原盘口，raw_symbol 和 market_id 保留原始品种。trade_id 为字符串。side 为主动方向，QFEX 采用原始 side，Lighter 的 is_maker_ask 为真时主动买入。price 和 size 是数值，price_text 和 size_text 保存原值。execution_type 保留普通、清算、减仓等事件类型。按用途筛选。
- 做因果回放先用 source=live，再按接收时间合并 Book 和 Trades。Lighter 订阅历史记录标识为 snapshot，仅纳入首次启动后、最近 24 小时内且未写过的成交，不能用其到达时间估计网络延迟。QFEX 不回补。两所均不能保证断线零漏单。不能用今天的成交填补 12 月 13 日至 14 日的历史盘口。
- 去重键为 exch、symbol、trade_id。SQLite 保留约 24 小时的已写 ID，未写记录在重启时恢复。最多每 30 秒封存一次，空批不生成文件。异常退出时尚未入 SQLite 的队列可能损失。保留约 5 GiB 磁盘阈值，低于阈值退出报警，无自动删除历史分片。注意监控磁盘和服务状态。
- 录制服务只负责 Trades。原 Book、Stats 的运行和开机策略保持独立，重启机器后需分别检查。QFEX 的定时盘口未提供订单排队位置，Trades 可用于估计成交量和队列消耗，不能证明自身真实成交。

## 安装及验证
VPS 已安装时无需重复安装。新环境需有原工程，复制 record_trades.py 到 /root/dextool，创建 data/trades 目录，将 dextool-trades.service 置于 /etc/systemd/system，执行 systemctl daemon-reload 和 systemctl enable --now dextool-trades。测试脚本应与 record_trades.py 同目录，执行 .venv/bin/python -B .trades_upgrade_v1/test_trades.py。使用公开 QFEX trade、Lighter trade/{market_id} 频道。
