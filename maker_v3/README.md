# Maker V3 首轮研究

2026-12-16 08:17:57 至 09:04:20 UTC，08:41:08 分割，训练末端和全窗口末端各留 6 秒。来源为 /home/lalaland/dextool/data 的实时 QFEX NEW 成交和 Lighter、Arcus、QFEX 盘口。仅研究，无下单接口。不是独立多日样本。
## 复算
- 在本地运行 python report.py、python evaluate.py、python verify.py。只需要标准库及所附 JSONL。校验包括时间分段、规模、排队量单调性、单标的持仓不重叠和现金流。
- 重新提取需要原始 VPS 目录及 DuckDB、NumPy、Pandas。在数据目录执行 python study.py > output.jsonl 和 python arcus.py > arcus.jsonl。脚本仅读取原始文件。两脚本分别做三所联合模型与 Arcus 降级模型。时间戳为 Unix 时间，额为美元近似，收益和价格变化为 bp。
## 预测
按秒读取本地时间已收到且年龄不超过 1 秒、点差低于 30bp 的盘口。按标的拟合无截距岭回归，预测未来 1 秒 QFEX 中价变化。L、A 分别用 Lighter、Arcus 的 200ms 和 1s 收益，LA 合并二者。F 是过去 5s QFEX 已收到的主动买卖名义差除以总额加 250，LAF 和 AF 加入该压力。特征和训练标签裁剪至正负 10。至少 60 个训练秒和 30 个测试秒，三所使用相同有效秒。signals.csv 中 r2_pct 为相对预测零变动的平方误差降幅，非胜率。signals 的触发门槛为预测绝对值至少 0.5bp。equity 指去除 US100、US500 和 NATGAS 后的其余标的，含 ETF、非美股等。
## 成交与退出
- 假定 QFEX 原最佳档每秒重新报价 250 美元，100ms 到达，到下一秒过期；到达时锁价或穿价拒单。按交易所时间匹配真实反向成交，排在当前档前方的数量设为 0、50% 或 100%，同价消耗排队量，穿过则清空前方队列，模拟成交不超过剩余委托和可用成交。撤单量不可见，忽略队列中取消。若到达时同档仍在，用决策与到达可见数量较大值。交易所时间与采集端时钟未独立校准，无法还原真实撮合顺序。
- comparison.csv 统计测试段潜在成交事件，按秒、品种及方向合并，允许事件重叠。mark 是收到成交后 1 秒 QFEX 中价相对挂价的方向收益。gross 是收到最后一笔成交后 5 秒按反向一档退出的毛收益，缺报价或深度不足不填零。common 是具备对应模型预测的样本，预测过滤剔除方向得分低于 −0.5bp 的报价；flow 直接按方向压力不高于 −0.5 剔除。三所和两所 common 不同。
- roundtrip_results.csv 使用队尾、单品种同时最多一手，按秒先到先占；同秒双向候选按首条被观察到的成交分组顺序处理。5 秒后按足量 QFEX 一档平仓，缺失时等到足量。weighted 是按实际部分成交金额加权的毛 bp。net 每笔按开仓名义计往返合计 1bp 成本，非真实费率，未计资金费。paired_mean 为可用子样本另加 Arcus 对冲的毛估算，最后一笔收到后 100ms 对冲，计划退出时独立平掉两腿，不计对冲费或额外资金占用。结果不能叠加。所有成交均为假设，不包括自己挂单对行情的影响。

## 从 Git 仓库运行
仓库只提供代码，不含行情、账户资料或回测中间文件。使用 Python 3.11+ 和包含相同窗口行情的 DEXTool 数据目录。需要安装 duckdb、numpy 和 pandas。以下命令在 Linux 下从 maker_v3 目录运行，DATA_DIR 指向包含 book 和 trades 分区的目录。

```bash
set -e
CODE_DIR="$(pwd)"
: "${DATA_DIR:?Set DATA_DIR to your DEXTool data directory}"
(cd "$DATA_DIR" && python "$CODE_DIR/study.py") > output.jsonl
(cd "$DATA_DIR" && python "$CODE_DIR/arcus.py") > arcus.jsonl
python report.py
python evaluate.py
python verify.py
```

两个提取脚本都固定使用上述时间窗，使用其他日期时需同步修改 start 和 end。录制器另见 ../dextool-trades/README.md。
