#!/usr/bin/env python3
"""QFEX 0 bps ALO 美股永续做市（qfex-rwa-mm）实盘双账本与微观执行复盘脚本。

支持分析：
  1. `qfex-rwa-mm/logs/ledger_mainnet.jsonl`（fill / markout / ledger_summary）
  2. 可选实盘 stdout/stderr 日志（解析拒单、熔断、硬止损、WS 断连）

用法示例：
  python3 scripts/qfex_review.py --ledger qfex-rwa-mm/logs/ledger_mainnet.jsonl
  python3 scripts/qfex_review.py --ledger qfex-rwa-mm/logs/ledger_mainnet.jsonl --log mainnet_live.log
  python3 scripts/qfex_review.py --self-test
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import sys
import tempfile
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional


def to_float(val: Any, default: float = 0.0) -> float:
    if val is None:
        return default
    try:
        return float(val)
    except (TypeError, ValueError):
        return default


def fmt_ts(ts_ms: Optional[int]) -> str:
    if not ts_ms:
        return "N/A"
    return dt.datetime.fromtimestamp(ts_ms / 1000.0, tz=dt.timezone.utc).strftime(
        "%Y-%m-%d %H:%M:%S UTC"
    )


def parse_ledger_jsonl(paths: Iterable[Path]) -> Dict[str, List[Dict[str, Any]]]:
    events: Dict[str, List[Dict[str, Any]]] = {
        "fill": [],
        "markout": [],
        "ledger_summary": [],
    }
    seen_trade_ids = set()
    seen_markout_keys = set()

    for path in paths:
        if not path.exists():
            raise FileNotFoundError(f"ledger file not found: {path}")
        with path.open("r", encoding="utf-8", errors="replace") as f:
            for line in f:
                line = line.strip()
                if not line:
                    continue
                try:
                    obj = json.loads(line)
                except json.JSONDecodeError:
                    continue
                ev = obj.get("event")
                if ev == "fill":
                    tid = obj.get("trade_id")
                    if tid and tid in seen_trade_ids:
                        continue
                    if tid:
                        seen_trade_ids.add(tid)
                    events["fill"].append(obj)
                elif ev == "markout":
                    key = (obj.get("trade_id"), obj.get("horizon_secs"))
                    if key[0] and key in seen_markout_keys:
                        continue
                    if key[0]:
                        seen_markout_keys.add(key)
                    events["markout"].append(obj)
                elif ev == "ledger_summary":
                    events["ledger_summary"].append(obj)
    return events


def parse_stdout_log(paths: Iterable[Path]) -> Dict[str, Any]:
    stats: Dict[str, Any] = {
        "hard_stop_loss_events": 0,
        "ws_disconnects": 0,
        "reduce_only_resyncs": 0,
        "parse_warnings": 0,
        "halt_reasons": Counter(),
    }
    for path in paths:
        if not path.exists():
            raise FileNotFoundError(f"log file not found: {path}")
        with path.open("r", encoding="utf-8", errors="replace") as f:
            for line in f:
                if "HARD STOP LOSS triggered" in line:
                    stats["hard_stop_loss_events"] += 1
                if "WS closed by server" in line or "WS read error" in line or "WS stream ended" in line:
                    stats["ws_disconnects"] += 1
                if "REDUCE_ONLY reject detected" in line:
                    stats["reduce_only_resyncs"] += 1
                if "payload parse warning" in line:
                    stats["parse_warnings"] += 1
                if "per-market halt active" in line:
                    for token in line.split():
                        if token.startswith("reason="):
                            stats["halt_reasons"][token.split("=", 1)[1].strip(",")] += 1
    return stats


def render_report(events: Dict[str, List[Dict[str, Any]]], log_stats: Optional[Dict[str, Any]]) -> str:
    fills = events["fill"]
    markouts = events["markout"]
    summaries = events["ledger_summary"]

    lines: List[str] = []
    lines.append("=" * 72)
    lines.append("QFEX 0 bps ALO RWA MM (qfex-rwa-mm) 实盘复盘报告")
    lines.append("=" * 72)

    all_ts = [int(x["ts_ms"]) for x in fills + markouts + summaries if x.get("ts_ms")]
    if all_ts:
        dur_h = (max(all_ts) - min(all_ts)) / 3_600_000.0
        lines.append(f"时间窗口: {fmt_ts(min(all_ts))} -> {fmt_ts(max(all_ts))} ({dur_h:.2f} h)")

    # 1. 账户权益与总览（跳过 equity_usd 为空的启动初始化帧，避免误算 +100 USD 假收益）
    if summaries:
        valid_eq_summaries = [s for s in summaries if s.get("equity_usd") is not None]
        last_s = summaries[-1]
        if valid_eq_summaries:
            eq0 = to_float(valid_eq_summaries[0].get("equity_usd"))
            eq1 = to_float(valid_eq_summaries[-1].get("equity_usd"))
            eq_line = f"权益变化: ${eq0:.4f} -> ${eq1:.4f} (Delta: {eq1 - eq0:+.4f} USD)"
        else:
            eq_line = "权益变化: N/A"
        lines.append(
            f"{eq_line} | "
            f"Realised={to_float(last_s.get('realised_pnl_usd')):+.4f} | "
            f"Unrealised={to_float(last_s.get('unrealised_pnl_usd')):+.4f} | "
            f"Funding={to_float(last_s.get('net_funding_usd')):+.4f}"
        )
        lv = int(last_s.get("lighter_valid_ticks") or 0)
        li = int(last_s.get("lighter_invalid_ticks") or 0)
        l_pct = (100.0 * lv / (lv + li)) if (lv + li) > 0 else 0.0
        lines.append(
            f"快锚防御: Lighter有效率={l_pct:.2f}% ({lv}/{lv+li}) | "
            f"离线/异常Halt={last_s.get('lighter_offline_halts', 0)} | "
            f"Jump撤单={last_s.get('lighter_jump_cancels', 0)} | "
            f"Basis防御={last_s.get('basis_defends', 0)} | "
            f"REDUCE_ONLY自愈={last_s.get('reduce_only_resyncs', 0)}"
        )
        lines.append(
            f"异步拒单: ALO_CROSS={last_s.get('reject_alo_cross', 0)} | "
            f"REDUCE_ONLY={last_s.get('reject_reduce_only', 0)} | "
            f"OTHER={last_s.get('reject_other', 0)}"
        )
        rtt = last_s.get("rtt") or {}
        for op, stat in sorted(rtt.items()):
            lines.append(
                f"操作 RTT [{op}]: total={stat.get('total_count', 0)} err={stat.get('errors', 0)} "
                f"P50={stat.get('p50_ms', 0):.2f}ms P95={stat.get('p95_ms', 0):.2f}ms P99={stat.get('p99_ms', 0):.2f}ms"
            )

    # 2. 成交与点差捕获
    total_notional = sum(to_float(f.get("notional_usd")) for f in fills)
    maker_cnt = sum(1 for f in fills if str(f.get("role", "")).upper() == "MAKER")
    taker_cnt = len(fills) - maker_cnt
    total_sc_usd = sum(to_float(f.get("spread_capture_usd")) for f in fills)
    total_fee_usd = sum(to_float(f.get("fee_usd")) for f in fills)
    sc_bps = (total_sc_usd / total_notional * 10_000.0) if total_notional > 0 else 0.0

    lines.append("-" * 72)
    lines.append(
        f"成交汇总: 总笔数={len(fills)} (Maker={maker_cnt}, Taker={taker_cnt}) | "
        f"成交额=${total_notional:,.2f} | 手续费=${total_fee_usd:.4f} | "
        f"纯点差捕获=${total_sc_usd:+.4f} ({sc_bps:+.2f} bps)"
    )

    # 按标的拆分
    by_sym_fills: Dict[str, List[Dict[str, Any]]] = defaultdict(list)
    for f in fills:
        by_sym_fills[str(f.get("symbol", "UNKNOWN"))].append(f)

    by_sym_mo: Dict[str, Dict[int, List[Dict[str, Any]]]] = defaultdict(lambda: defaultdict(list))
    for m in markouts:
        by_sym_mo[str(m.get("symbol", "UNKNOWN"))][int(m.get("horizon_secs", 0))].append(m)

    for sym in sorted(by_sym_fills.keys()):
        s_fills = by_sym_fills[sym]
        s_notional = sum(to_float(f.get("notional_usd")) for f in s_fills)
        s_sc = sum(to_float(f.get("spread_capture_usd")) for f in s_fills)
        mo_parts = []
        for h in (1, 5, 30):
            ms = by_sym_mo[sym].get(h, [])
            if ms:
                mo_usd = sum(to_float(x.get("markout_usd")) for x in ms)
                mo_notional = sum(to_float(x.get("fill_price")) * to_float(x.get("size")) for x in ms)
                mo_bps = (mo_usd / mo_notional * 10_000.0) if mo_notional > 0 else 0.0
                mo_parts.append(f"{h}s:{mo_bps:+.2f}bp(${mo_usd:+.4f},n={len(ms)})")
        lines.append(
            f"  [{sym}] fills={len(s_fills)} notional=${s_notional:,.2f} "
            f"spread_cap=${s_sc:+.4f} | " + (" ".join(mo_parts) if mo_parts else "markout=N/A")
        )

    if log_stats is not None:
        lines.append("-" * 72)
        lines.append(
            f"日志告警: HardStop={log_stats['hard_stop_loss_events']} | "
            f"WS断连={log_stats['ws_disconnects']} | "
            f"REDUCE_ONLY自愈={log_stats['reduce_only_resyncs']} | "
            f"ParseWarn={log_stats['parse_warnings']}"
        )
        if log_stats["halt_reasons"]:
            lines.append("熔断分布: " + ", ".join(f"{k}={v}" for k, v in log_stats["halt_reasons"].most_common()))

    lines.append("=" * 72)
    return "\n".join(lines)


def run_self_test() -> int:
    sample_lines = [
        {
            "event": "ledger_summary",
            "ts_ms": 1797050000000,
            "equity_usd": "100.0000",
            "realised_pnl_usd": "0.0000",
            "unrealised_pnl_usd": "0.0000",
            "net_funding_usd": "0.0000",
            "lighter_valid_ticks": 98,
            "lighter_invalid_ticks": 2,
            "lighter_jump_cancels": 12,
            "basis_defends": 3,
            "reduce_only_resyncs": 0,
            "rtt": {"cancel_order": {"total_count": 20, "errors": 0, "p50_ms": 4.65, "p95_ms": 5.20, "p99_ms": 5.80}},
        },
        {
            "event": "fill",
            "ts_ms": 1797050010000,
            "trade_id": "t-1",
            "symbol": "MSTR-USD",
            "side": "BUY",
            "role": "MAKER",
            "price": "62.15",
            "size": "0.25",
            "notional_usd": "15.5375",
            "fee_usd": "0",
            "spread_capture_usd": "0.0050",
        },
        {
            "event": "markout",
            "ts_ms": 1797050011000,
            "trade_id": "t-1",
            "symbol": "MSTR-USD",
            "horizon_secs": 1,
            "fill_price": "62.15",
            "size": "0.25",
            "markout_usd": "0.0075",
        },
        {
            "event": "ledger_summary",
            "ts_ms": 1797053600000,
            "equity_usd": "100.1200",
            "realised_pnl_usd": "0.1200",
            "unrealised_pnl_usd": "0.0000",
            "net_funding_usd": "0.0000",
            "lighter_valid_ticks": 990,
            "lighter_invalid_ticks": 10,
            "lighter_jump_cancels": 45,
            "basis_defends": 8,
            "reduce_only_resyncs": 0,
            "rtt": {"cancel_order": {"total_count": 120, "errors": 0, "p50_ms": 4.70, "p95_ms": 5.30, "p99_ms": 6.10}},
        },
    ]
    with tempfile.TemporaryDirectory() as td:
        p = Path(td) / "ledger.jsonl"
        p.write_text("\n".join(json.dumps(x) for x in sample_lines) + "\n", encoding="utf-8")
        evs = parse_ledger_jsonl([p])
        report = render_report(evs, None)
        assert "MSTR-USD" in report
        assert "+0.1200 USD" in report
        assert "99.00%" in report
        print(report)
    print("self-test PASSED")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="QFEX RWA MM 双账本复盘工具")
    parser.add_argument("--ledger", nargs="+", type=Path, help="ledger_*.jsonl 路径")
    parser.add_argument("--log", nargs="*", type=Path, default=[], help="可选实盘 stdout 日志")
    parser.add_argument("--self-test", action="store_true", help="运行内置自测")
    args = parser.parse_args()

    if args.self_test:
        return run_self_test()
    if not args.ledger:
        parser.error("必须提供 --ledger 或使用 --self-test")

    evs = parse_ledger_jsonl(args.ledger)
    log_stats = parse_stdout_log(args.log) if args.log else None
    print(render_report(evs, log_stats))
    return 0


if __name__ == "__main__":
    sys.exit(main())
