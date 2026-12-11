#!/usr/bin/env python3
"""Arcus RWA MM (arcus-rwa-mm) 实盘双账本与微观执行复盘脚本。

支持直接分析：
  1. `arcus-rwa-mm/logs/ledger_mainnet.jsonl`（fill / markout / funding / ledger_summary）
  2. 可选实盘 stdout/stderr 日志（解析拒单原因、撤单竞态、熔断告警、撤单池余量，或在无 jsonl 时兜底提取 ledger_summary）

用法示例：
  python3 scripts/arcus_review.py --ledger arcus-rwa-mm/logs/ledger_mainnet.jsonl
  python3 scripts/arcus_review.py --ledger arcus-rwa-mm/logs/ledger_mainnet.jsonl --log mainnet_live.log
  python3 scripts/arcus_review.py --log mainnet_live.log
  python3 scripts/arcus_review.py --self-test
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import math
import re
import sys
import tempfile
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple


SUMMARY_IN_LOG_RE = re.compile(r"summary=(\{.*\})\s*$")
DISARM_REMAINING_RE = re.compile(r'"pool":"cancel","remaining":(\d+)')
REJECT_REASON_RE = re.compile(r'reason=Some\("([^"]+)"\)')
HALT_REASON_RE = re.compile(r"reason=([A-Z0-9_]+)")


def to_float(val: Any, default: float = 0.0) -> float:
    if val is None:
        return default
    try:
        return float(val)
    except (TypeError, ValueError):
        return default


def to_opt_float(val: Any) -> Optional[float]:
    if val is None:
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def fmt_ts(ts_ms: Optional[int]) -> str:
    if not ts_ms:
        return "N/A"
    return dt.datetime.fromtimestamp(ts_ms / 1000.0, tz=dt.timezone.utc).strftime(
        "%Y-%m-%d %H:%M:%S UTC"
    )


def is_us_rth_utc(ts_ms: int) -> bool:
    """近似判断美股常规交易时段（冬令时 14:30-21:00 UTC / 夏令时 13:30-20:00 UTC；取 13:30-21:00 UTC 宽窗口，排除周末）。"""
    t = dt.datetime.fromtimestamp(ts_ms / 1000.0, tz=dt.timezone.utc)
    if t.weekday() >= 5:
        return False
    mins = t.hour * 60 + t.minute
    return (13 * 60 + 30) <= mins < (21 * 60)


def parse_ledger_jsonl(paths: Iterable[Path]) -> Dict[str, List[Dict[str, Any]]]:
    events: Dict[str, List[Dict[str, Any]]] = {
        "fill": [],
        "markout": [],
        "funding": [],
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
                elif ev == "funding":
                    events["funding"].append(obj)
                elif ev == "ledger_summary":
                    events["ledger_summary"].append(obj)
    return events


def parse_stdout_log(paths: Iterable[Path]) -> Dict[str, Any]:
    stats: Dict[str, Any] = {
        "reject_reasons": Counter(),
        "halt_reasons": Counter(),
        "rate_limit_low_alerts": 0,
        "zero_equity_warns": 0,
        "hard_stop_loss_events": 0,
        "ws_disconnects": 0,
        "non_2xx_posts": 0,
        "cancel_pool_remaining_samples": [],
        "embedded_summaries": [],
        "post_only_cross_debug": 0,
        "order_not_found_debug": 0,
    }
    for path in paths:
        if not path.exists():
            raise FileNotFoundError(f"log file not found: {path}")
        with path.open("r", encoding="utf-8", errors="replace") as f:
            for line in f:
                if "ledger_summary" in line:
                    m = SUMMARY_IN_LOG_RE.search(line)
                    if m:
                        try:
                            stats["embedded_summaries"].append(json.loads(m.group(1)))
                        except json.JSONDecodeError:
                            pass
                if "order rejected by matching engine" in line:
                    m = REJECT_REASON_RE.search(line)
                    reason = m.group(1) if m else "UNKNOWN"
                    stats["reject_reasons"][reason] += 1
                if "POST_ONLY_WOULD_CROSS; applying single-side short backoff" in line:
                    stats["post_only_cross_debug"] += 1
                if "ORDER_NOT_FOUND cancel race" in line:
                    stats["order_not_found_debug"] += 1
                if "per-market halt active" in line:
                    m = HALT_REASON_RE.search(line)
                    reason = m.group(1) if m else "UNKNOWN"
                    stats["halt_reasons"][reason] += 1
                if "Arcus rate limit low watermark alert" in line:
                    stats["rate_limit_low_alerts"] += 1
                if "REST /v1/account equity is zero" in line:
                    stats["zero_equity_warns"] += 1
                if "HARD STOP LOSS triggered" in line or "hard stop-loss breached" in line:
                    stats["hard_stop_loss_events"] += 1
                if "WS closed by peer" in line or "WS read error" in line or "WS stream ended" in line:
                    stats["ws_disconnects"] += 1
                if "WS post returned non-2xx" in line:
                    stats["non_2xx_posts"] += 1
                if "remaining" in line and '"pool":"cancel"' in line:
                    m = DISARM_REMAINING_RE.search(line)
                    if m:
                        stats["cancel_pool_remaining_samples"].append(int(m.group(1)))
    return stats


def filter_since(rows: List[Dict[str, Any]], cutoff_ms: Optional[int]) -> List[Dict[str, Any]]:
    if cutoff_ms is None:
        return rows
    return [r for r in rows if int(r.get("ts_ms") or 0) >= cutoff_ms]


def compute_report(
    events: Dict[str, List[Dict[str, Any]]],
    log_stats: Optional[Dict[str, Any]] = None,
    since_hours: Optional[float] = None,
) -> Dict[str, Any]:
    summaries = list(events.get("ledger_summary", []))
    if not summaries and log_stats and log_stats.get("embedded_summaries"):
        summaries = list(log_stats["embedded_summaries"])

    fills = list(events.get("fill", []))
    markouts = list(events.get("markout", []))
    fundings = list(events.get("funding", []))

    all_ts = [
        int(x["ts_ms"])
        for x in (fills + markouts + fundings + summaries)
        if x.get("ts_ms") is not None
    ]
    latest_ts_ms = max(all_ts) if all_ts else None
    cutoff_ms = (
        int(latest_ts_ms - since_hours * 3_600_000)
        if (since_hours is not None and latest_ts_ms is not None)
        else None
    )

    fills = filter_since(fills, cutoff_ms)
    markouts = filter_since(markouts, cutoff_ms)
    fundings = filter_since(fundings, cutoff_ms)
    summaries = filter_since(summaries, cutoff_ms)
    summaries.sort(key=lambda x: int(x.get("ts_ms") or 0))

    active_ts = [
        int(x["ts_ms"])
        for x in (fills + markouts + fundings + summaries)
        if x.get("ts_ms") is not None
    ]
    start_ts_ms = min(active_ts) if active_ts else None
    end_ts_ms = max(active_ts) if active_ts else None
    duration_mins = (
        (end_ts_ms - start_ts_ms) / 60_000.0
        if (start_ts_ms is not None and end_ts_ms is not None and end_ts_ms >= start_ts_ms)
        else 0.0
    )

    # 1. Fill & Spread Capture Aggregation
    fill_by_trade_id: Dict[str, Dict[str, Any]] = {}
    maker_fills = 0
    taker_fills = 0
    forced_liqs = 0
    total_notional = 0.0
    total_fees = 0.0
    total_closed_pnl = 0.0
    total_spread_cap_usd = 0.0
    weighted_spread_bps_num = 0.0

    by_symbol: Dict[str, Dict[str, float]] = defaultdict(
        lambda: {"fills": 0, "buy_fills": 0, "sell_fills": 0, "notional": 0.0, "spread_usd": 0.0, "fees": 0.0, "closed_pnl": 0.0}
    )
    by_session: Dict[str, Dict[str, float]] = defaultdict(
        lambda: {"fills": 0, "notional": 0.0, "spread_usd": 0.0, "mk30_usd": 0.0, "mk30_notional": 0.0, "mk30_good": 0, "mk30_total": 0}
    )

    for f in fills:
        tid = f.get("trade_id")
        if tid:
            fill_by_trade_id[tid] = f
        role = str(f.get("role", "")).upper()
        if role == "TAKER":
            taker_fills += 1
        else:
            maker_fills += 1
        if f.get("forced_liquidation"):
            forced_liqs += 1

        notional = to_float(f.get("notional_usd"))
        if notional <= 0.0:
            notional = to_float(f.get("price")) * to_float(f.get("size"))
        fee = to_float(f.get("fee_usd"))
        cpnl = to_float(f.get("closed_pnl_usd"))
        sc_usd = to_float(f.get("spread_capture_usd"))
        sc_bps = to_float(f.get("spread_capture_bps"))

        total_notional += notional
        total_fees += fee
        total_closed_pnl += cpnl
        total_spread_cap_usd += sc_usd
        weighted_spread_bps_num += sc_bps * notional

        sym = str(f.get("symbol") or f"MKT-{f.get('market_id', '?')}")
        s = by_symbol[sym]
        s["fills"] += 1
        if str(f.get("side", "")).upper() == "BUY":
            s["buy_fills"] += 1
        else:
            s["sell_fills"] += 1
        s["notional"] += notional
        s["spread_usd"] += sc_usd
        s["fees"] += fee
        s["closed_pnl"] += cpnl

        sess = "RTH" if is_us_rth_utc(int(f.get("ts_ms") or 0)) else "OFF_HOURS"
        by_session[sess]["fills"] += 1
        by_session[sess]["notional"] += notional
        by_session[sess]["spread_usd"] += sc_usd

    vw_spread_bps = (weighted_spread_bps_num / total_notional) if total_notional > 0 else 0.0
    effective_fee_bps = (total_fees / total_notional * 10_000.0) if total_notional > 0 else 0.0

    # 2. Markout (1s / 5s / 30s) Aggregation & Good/Toxic Split
    markout_summary: Dict[int, Dict[str, Any]] = {}
    for h in (1, 5, 30):
        rows = [m for m in markouts if int(m.get("horizon_secs") or 0) == h]
        n = len(rows)
        good = 0
        toxic = 0
        tot_usd = 0.0
        tot_notional = 0.0
        vw_bps_num = 0.0
        for m in rows:
            bps = to_float(m.get("markout_bps"))
            usd = to_float(m.get("markout_usd"))
            notional = to_float(m.get("fill_price")) * to_float(m.get("size"))
            if bps >= 0.0:
                good += 1
            else:
                toxic += 1
            tot_usd += usd
            tot_notional += notional
            vw_bps_num += bps * notional

            if h == 30:
                fill_ts = int(
                    fill_by_trade_id.get(m.get("trade_id", ""), {}).get("ts_ms")
                    or m.get("ts_ms")
                    or 0
                )
                sess = "RTH" if is_us_rth_utc(fill_ts) else "OFF_HOURS"
                by_session[sess]["mk30_usd"] += usd
                by_session[sess]["mk30_notional"] += notional
                by_session[sess]["mk30_total"] += 1
                if bps >= 0.0:
                    by_session[sess]["mk30_good"] += 1

        markout_summary[h] = {
            "count": n,
            "good_count": good,
            "toxic_count": toxic,
            "good_pct": (good / n * 100.0) if n > 0 else None,
            "vw_bps": (vw_bps_num / tot_notional) if tot_notional > 0 else None,
            "total_usd": tot_usd,
        }

    # 3. Funding
    total_funding_usd = sum(to_float(x.get("payment_usd")) for x in fundings)

    # 4. Equity & Latest Summary (RTT / Counters)
    equities = [
        to_opt_float(s.get("exchange_equity_usd"))
        for s in summaries
        if to_opt_float(s.get("exchange_equity_usd")) is not None
    ]
    free_colls = [
        to_opt_float(s.get("free_collateral_usd"))
        for s in summaries
        if to_opt_float(s.get("free_collateral_usd")) is not None
    ]
    first_eq = equities[0] if equities else None
    last_eq = equities[-1] if equities else None
    min_eq = min(equities) if equities else None
    max_eq = max(equities) if equities else None
    eq_delta = (last_eq - first_eq) if (first_eq is not None and last_eq is not None) else None

    latest_summary = summaries[-1] if summaries else {}
    rtt_latest = latest_summary.get("rtt") or {}

    # If no fill events (e.g. log-only mode), fall back to latest_summary totals
    if not fills and latest_summary:
        maker_fills = int(latest_summary.get("maker_fills") or 0)
        taker_fills = int(latest_summary.get("taker_fills") or 0)
        total_notional = to_float(latest_summary.get("notional_usd"))
        total_fees = to_float(latest_summary.get("fees_usd"))
        total_closed_pnl = to_float(latest_summary.get("closed_pnl_usd"))
        total_spread_cap_usd = to_float(latest_summary.get("spread_capture_usd"))
        total_funding_usd = to_float(latest_summary.get("funding_usd"))

    net_realized_ledger_usd = total_closed_pnl + total_funding_usd - total_fees

    # Cancel pool burn estimate（优先使用累计 total，避免 rtt 滑动窗口 n=1000 截断）
    place_rtt = rtt_latest.get("placeOrder") or {}
    cancel_rtt = rtt_latest.get("cancelOrder") or {}
    sc_rtt = rtt_latest.get("scheduleCancelArm") or {}
    n_place = int(place_rtt.get("total") or place_rtt.get("n") or 0)
    n_cancel = int(cancel_rtt.get("total") or cancel_rtt.get("n") or 0)
    n_sc_arm = int(sc_rtt.get("total") or sc_rtt.get("n") or 0)
    place_is_capped = ("total" not in place_rtt) and (int(place_rtt.get("n") or 0) >= 1000)
    total_rpc_errors = sum(int((v or {}).get("errors") or 0) for v in rtt_latest.values())
    cancels_per_min = (n_cancel / duration_mins) if duration_mins > 0 else 0.0
    places_per_min = (n_place / duration_mins) if duration_mins > 0 else 0.0
    async_rejects_summary = latest_summary.get("async_rejects")
    bulk_defense_summary = latest_summary.get("bulk_defense")
    lighter_defense_summary = latest_summary.get("lighter_defense")
    implied_async_rejects = (
        None
        if place_is_capped
        else max(0, n_place - n_cancel - (maker_fills + taker_fills))
    )

    # 5. 100u -> 300u Gate Checklist
    total_fills = maker_fills + taker_fills
    mk30 = markout_summary[30]
    gates = {
        "equity_tracked_positive": (
            "PASS"
            if (last_eq is not None and last_eq > 0.0)
            else ("FAIL (equity=0 or missing)" if summaries else "INSUFFICIENT_DATA")
        ),
        "zero_rpc_errors": "PASS" if total_rpc_errors == 0 else f"WARN ({total_rpc_errors} errors)",
        "maker_fee_zero_bps": (
            "INSUFFICIENT_DATA (0 fills)"
            if total_fills == 0
            else ("PASS (0 bps)" if abs(effective_fee_bps) < 0.01 else f"WARN ({effective_fee_bps:.3f} bps)")
        ),
        "taker_ratio_zero": (
            "INSUFFICIENT_DATA (0 fills)"
            if total_fills == 0
            else ("PASS (100% ALO Maker)" if taker_fills == 0 else f"WARN ({taker_fills} taker fills)")
        ),
        "markout_30s_positive": (
            f"INSUFFICIENT_DATA ({mk30['count']}/10 fills)"
            if mk30["count"] < 10
            else (
                f"PASS ({mk30['vw_bps']:+.2f} bps)"
                if (mk30["vw_bps"] is not None and mk30["vw_bps"] > 0.0)
                else f"WARN ({mk30['vw_bps']:+.2f} bps)"
            )
        ),
        "cancel_rate_healthy": (
            "PASS" if cancels_per_min <= 60.0 else f"WARN ({cancels_per_min:.1f}/min)"
        ),
    }

    return {
        "window": {
            "start_utc": fmt_ts(start_ts_ms),
            "end_utc": fmt_ts(end_ts_ms),
            "duration_mins": round(duration_mins, 2),
            "summary_snapshots": len(summaries),
        },
        "equity": {
            "first_usd": first_eq,
            "last_usd": last_eq,
            "min_usd": min_eq,
            "max_usd": max_eq,
            "delta_usd": eq_delta,
            "last_free_collateral_usd": free_colls[-1] if free_colls else None,
        },
        "ledger": {
            "maker_fills": maker_fills,
            "taker_fills": taker_fills,
            "forced_liquidations": forced_liqs,
            "notional_usd": round(total_notional, 4),
            "spread_capture_usd": round(total_spread_cap_usd, 5),
            "spread_capture_vw_bps": round(vw_spread_bps, 3),
            "closed_pnl_usd": round(total_closed_pnl, 4),
            "funding_usd": round(total_funding_usd, 5),
            "fees_usd": round(total_fees, 5),
            "effective_fee_bps": round(effective_fee_bps, 4),
            "net_realized_ledger_usd": round(net_realized_ledger_usd, 4),
        },
        "markout": markout_summary,
        "by_symbol": dict(by_symbol),
        "by_session": dict(by_session),
        "execution": {
            "rtt": rtt_latest,
            "places_total": n_place,
            "cancels_total": n_cancel,
            "places_per_min": round(places_per_min, 2),
            "cancels_per_min": round(cancels_per_min, 2),
            "schedule_cancel_arms": n_sc_arm,
            "implied_async_rejects": implied_async_rejects,
            "async_rejects": async_rejects_summary,
            "bulk_defense": bulk_defense_summary,
            "lighter_defense": lighter_defense_summary,
            "total_rpc_errors": total_rpc_errors,
        },
        "log_audit": (
            {
                "reject_reasons": dict(log_stats["reject_reasons"]),
                "halt_reasons": dict(log_stats["halt_reasons"]),
                "post_only_cross_debug": log_stats["post_only_cross_debug"],
                "order_not_found_debug": log_stats["order_not_found_debug"],
                "rate_limit_low_alerts": log_stats["rate_limit_low_alerts"],
                "zero_equity_warns": log_stats["zero_equity_warns"],
                "hard_stop_loss_events": log_stats["hard_stop_loss_events"],
                "ws_disconnects": log_stats["ws_disconnects"],
                "non_2xx_posts": log_stats["non_2xx_posts"],
                "min_cancel_pool_remaining": (
                    min(log_stats["cancel_pool_remaining_samples"])
                    if log_stats["cancel_pool_remaining_samples"]
                    else None
                ),
            }
            if log_stats
            else None
        ),
        "gates_100u_to_300u": gates,
    }


def render_text_report(r: Dict[str, Any]) -> str:
    lines: List[str] = []
    w = r["window"]
    eq = r["equity"]
    lg = r["ledger"]
    ex = r["execution"]

    lines.append("=" * 72)
    lines.append("Arcus RWA MM 实盘复盘报告 (arcus_review.py)")
    lines.append("=" * 72)
    lines.append(
        f"统计区间: {w['start_utc']} -> {w['end_utc']} ({w['duration_mins']:.1f} min, {w['summary_snapshots']} snapshots)"
    )

    lines.append("\n[1] 账户权益与双账本对照")
    if eq["last_usd"] is not None:
        delta_s = f"{eq['delta_usd']:+.4f}" if eq["delta_usd"] is not None else "N/A"
        lines.append(
            f"  交易所权益 (USD): 起始={eq['first_usd']:.4f} | 最新={eq['last_usd']:.4f} "
            f"| 区间=[{eq['min_usd']:.4f}, {eq['max_usd']:.4f}] | 净变动={delta_s}"
        )
        if eq["last_free_collateral_usd"] is not None:
            lines.append(f"  最新可用保证金 : {eq['last_free_collateral_usd']:.4f} USD")
    else:
        lines.append("  交易所权益 (USD): N/A（尚无 account 快照）")
    lines.append(
        f"  独立双账本净收益: {lg['net_realized_ledger_usd']:+.4f} USD "
        f"(closed_pnl={lg['closed_pnl_usd']:+.4f}, funding={lg['funding_usd']:+.5f}, fees={lg['fees_usd']:.5f})"
    )

    lines.append("\n[2] 成交结构、费率核验与队列 Markout (好单 vs 毒单)")
    total_fills = lg["maker_fills"] + lg["taker_fills"]
    lines.append(
        f"  成交笔数: total={total_fills} (Maker={lg['maker_fills']}, Taker={lg['taker_fills']}, Liq={lg['forced_liquidations']}) "
        f"| 名义成交额=${lg['notional_usd']:,.2f}"
    )
    lines.append(
        f"  实测费率: {lg['effective_fee_bps']:.4f} bps (目标 0.0000 bps) "
        f"| 纯点差捕获: {lg['spread_capture_vw_bps']:+.3f} bps (${lg['spread_capture_usd']:+.5f})"
    )
    for h in (1, 5, 30):
        m = r["markout"][h]
        if m["count"] > 0:
            lines.append(
                f"  Markout {h:>2}s: N={m['count']:<4} | 好单={m['good_count']} ({m['good_pct']:.1f}%) "
                f"| 毒单={m['toxic_count']} ({100.0 - m['good_pct']:.1f}%) "
                f"| VW={m['vw_bps']:+.3f} bps | USD=${m['total_usd']:+.5f}"
            )
        else:
            lines.append(f"  Markout {h:>2}s: N=0")

    if r["by_symbol"]:
        lines.append("  分标的明细:")
        for sym, s in sorted(r["by_symbol"].items()):
            vw_sc = (s["spread_usd"] / s["notional"] * 10_000.0) if s["notional"] > 0 else 0.0
            lines.append(
                f"    - {sym:<10} fills={int(s['fills'])} (B:{int(s['buy_fills'])}/S:{int(s['sell_fills'])}) "
                f"notional=${s['notional']:,.2f} spread={vw_sc:+.2f}bp (${s['spread_usd']:+.4f}) "
                f"closed_pnl=${s['closed_pnl']:+.4f}"
            )

    if r["by_session"]:
        lines.append("  分时段拆解 (RTH 13:30-21:00 UTC vs 盘外):")
        for sess in ("RTH", "OFF_HOURS"):
            if sess not in r["by_session"]:
                continue
            s = r["by_session"][sess]
            mk_bps = (s["mk30_usd"] / s["mk30_notional"] * 10_000.0) if s["mk30_notional"] > 0 else 0.0
            good_pct = (s["mk30_good"] / s["mk30_total"] * 100.0) if s["mk30_total"] > 0 else 0.0
            lines.append(
                f"    - {sess:<9} fills={int(s['fills'])} notional=${s['notional']:,.2f} "
                f"mk30={mk_bps:+.2f}bp (good={good_pct:.1f}%, N={int(s['mk30_total'])})"
            )

    lines.append("\n[3] 执行 RTT、速率、异步拒单与 BULK 快锚防御")
    for op in ("placeOrder", "cancelOrder", "scheduleCancelArm"):
        st = ex["rtt"].get(op)
        if st:
            tot = st.get("total", st["n"])
            lines.append(
                f"  {op:<18}: total={tot:<6} (win={st['n']:<4}) err={st['errors']:<3} "
                f"P50={st['p50_ms']:.2f}ms P95={st['p95_ms']:.2f}ms P99={st['p99_ms']:.2f}ms"
            )
    if ex.get("async_rejects"):
        ar = ex["async_rejects"]
        lines.append(
            f"  频次与异步拒单: place={ex['places_per_min']:.1f}/min | cancel={ex['cancels_per_min']:.1f}/min "
            f"| POST_ONLY_WOULD_CROSS={ar.get('post_only_would_cross', 0)} "
            f"| ORDER_NOT_FOUND={ar.get('order_not_found', 0)} | other={ar.get('other', 0)}"
        )
    else:
        est = (
            "N/A(旧版n=1000截断)"
            if ex["implied_async_rejects"] is None
            else str(ex["implied_async_rejects"])
        )
        lines.append(
            f"  频次估算: place={ex['places_per_min']:.1f}/min | cancel={ex['cancels_per_min']:.1f}/min "
            f"| 估算异步拒单={est}"
        )
    if ex.get("bulk_defense"):
        bd = ex["bulk_defense"]
        lines.append(
            f"  BULK 快锚防御 : valid={bd.get('valid_ticks', 0)} / invalid={bd.get('invalid_ticks', 0)} "
            f"({bd.get('valid_pct', 0.0):.1f}%) | jump_cancels={bd.get('jump_cancels', 0)} "
            f"| basis_defends={bd.get('basis_defends', 0)}"
        )
    if ex.get("lighter_defense"):
        ld = ex["lighter_defense"]
        lines.append(
            f"  Lighter 快锚  : valid={ld.get('valid_ticks', 0)} / invalid={ld.get('invalid_ticks', 0)} "
            f"({ld.get('valid_pct', 0.0):.1f}%) | jump_cancels={ld.get('jump_cancels', 0)}"
        )

    if r["log_audit"]:
        la = r["log_audit"]
        lines.append("\n[4] 实盘日志审计 (告警/拒单/熔断)")
        lines.append(
            f"  WS断线={la['ws_disconnects']} | 非2xx回包={la['non_2xx_posts']} "
            f"| 限流低水位={la['rate_limit_low_alerts']} | 0权益告警={la['zero_equity_warns']} "
            f"| 硬止损触发={la['hard_stop_loss_events']}"
        )
        if la["min_cancel_pool_remaining"] is not None:
            lines.append(f"  观测最低撤单池余量: {la['min_cancel_pool_remaining']}")
        if la["reject_reasons"]:
            lines.append(f"  WARN 拒单分布 : {la['reject_reasons']}")
        if la["post_only_cross_debug"] or la["order_not_found_debug"]:
            lines.append(
                f"  DEBUG 拒单计数: POST_ONLY_WOULD_CROSS={la['post_only_cross_debug']}, "
                f"ORDER_NOT_FOUND={la['order_not_found_debug']}"
            )
        if la["halt_reasons"]:
            lines.append(f"  单标的熔断分布: {la['halt_reasons']}")

    lines.append("\n[5] 100u -> 300u 放量门禁自检")
    for k, v in r["gates_100u_to_300u"].items():
        lines.append(f"  - {k:<24}: {v}")
    lines.append("=" * 72)
    return "\n".join(lines)


def run_self_test() -> None:
    sample_ledger = [
        {
            "event": "ledger_summary",
            "ts_ms": 1796999400000,  # 2026-12-11 14:30:00 UTC (RTH)
            "maker_fills": 0,
            "taker_fills": 0,
            "notional_usd": "0",
            "spread_capture_usd": "0",
            "fees_usd": "0",
            "funding_usd": "0",
            "closed_pnl_usd": "0",
            "net_realized_ledger_usd": "0.0000",
            "exchange_equity_usd": "100.0000",
            "free_collateral_usd": "100.0000",
            "rtt": {},
        },
        {
            "event": "fill",
            "ts_ms": 1796999460000,
            "trade_id": "t-1",
            "market_id": 19,
            "symbol": "CRCL-USD",
            "side": "BUY",
            "role": "MAKER",
            "price": "47.50",
            "size": "0.20",
            "notional_usd": "9.5000",
            "fee_usd": "0",
            "closed_pnl_usd": "0",
            "spread_capture_bps": "1.050",
            "spread_capture_usd": "0.00100",
            "forced_liquidation": False,
        },
        {
            "event": "fill",
            "ts_ms": 1796999520000,
            "trade_id": "t-2",
            "market_id": 19,
            "symbol": "CRCL-USD",
            "side": "SELL",
            "role": "MAKER",
            "price": "47.52",
            "size": "0.20",
            "notional_usd": "9.5040",
            "fee_usd": "0",
            "closed_pnl_usd": "0.0040",
            "spread_capture_bps": "1.050",
            "spread_capture_usd": "0.00100",
            "forced_liquidation": False,
        },
        {
            "event": "markout",
            "ts_ms": 1796999490000,
            "trade_id": "t-1",
            "market_id": 19,
            "symbol": "CRCL-USD",
            "side": "BUY",
            "horizon_secs": 30,
            "fill_price": "47.50",
            "mid_after": "47.515",
            "size": "0.20",
            "markout_bps": "3.158",
            "markout_usd": "0.00300",
        },
        {
            "event": "markout",
            "ts_ms": 1796999550000,
            "trade_id": "t-2",
            "market_id": 19,
            "symbol": "CRCL-USD",
            "side": "SELL",
            "horizon_secs": 30,
            "fill_price": "47.52",
            "mid_after": "47.53",
            "size": "0.20",
            "markout_bps": "-2.104",
            "markout_usd": "-0.00200",
        },
        {
            "event": "ledger_summary",
            "ts_ms": 1797000000000,
            "maker_fills": 2,
            "taker_fills": 0,
            "notional_usd": "19.00",
            "spread_capture_usd": "0.0020",
            "fees_usd": "0",
            "funding_usd": "0",
            "closed_pnl_usd": "0.0040",
            "net_realized_ledger_usd": "0.0040",
            "exchange_equity_usd": "100.0040",
            "free_collateral_usd": "100.0040",
            "rtt": {
                "placeOrder": {"n": 1000, "total": 1250, "errors": 0, "p50_ms": 8.1, "p95_ms": 15.2, "p99_ms": 19.0},
                "cancelOrder": {"n": 600, "total": 600, "errors": 0, "p50_ms": 8.5, "p95_ms": 14.0, "p99_ms": 16.0},
            },
            "async_rejects": {
                "post_only_would_cross": 180,
                "order_not_found": 5,
                "other": 0,
            },
            "bulk_defense": {
                "valid_ticks": 900,
                "invalid_ticks": 100,
                "valid_pct": 90.0,
                "jump_cancels": 42,
                "basis_defends": 15,
            },
        },
    ]

    sample_log = "\n".join(
        [
            '2026-12-11T14:31:00Z WARN arcus_rwa_mm::live: order rejected by matching engine market_id=0 side=Buy reason=Some("ORDER_NOT_FOUND")',
            '2026-12-11T14:32:00Z INFO arcus_rwa_mm::execution::arcus_ws_exec: scheduleCancel disarm confirmed ack={"rateLimit":{"pool":"cancel","remaining":39100}}',
        ]
    )

    with tempfile.TemporaryDirectory() as td:
        lp = Path(td) / "ledger.jsonl"
        sp = Path(td) / "stdout.log"
        lp.write_text("\n".join(json.dumps(x) for x in sample_ledger), encoding="utf-8")
        sp.write_text(sample_log, encoding="utf-8")

        evs = parse_ledger_jsonl([lp])
        lstats = parse_stdout_log([sp])
        rep = compute_report(evs, lstats)

        assert rep["ledger"]["maker_fills"] == 2
        assert rep["ledger"]["taker_fills"] == 0
        assert math.isclose(rep["ledger"]["effective_fee_bps"], 0.0, abs_tol=1e-9)
        assert math.isclose(rep["equity"]["delta_usd"], 0.004, abs_tol=1e-6)
        assert rep["markout"][30]["count"] == 2
        assert rep["markout"][30]["good_count"] == 1
        assert rep["markout"][30]["toxic_count"] == 1
        assert rep["log_audit"]["reject_reasons"]["ORDER_NOT_FOUND"] == 1
        assert rep["log_audit"]["min_cancel_pool_remaining"] == 39100
        assert rep["gates_100u_to_300u"]["equity_tracked_positive"] == "PASS"
        assert rep["gates_100u_to_300u"]["maker_fee_zero_bps"] == "PASS (0 bps)"
        assert rep["execution"]["places_total"] == 1250
        assert rep["execution"]["async_rejects"]["post_only_would_cross"] == 180
        assert rep["execution"]["bulk_defense"]["jump_cancels"] == 42
        txt = render_text_report(rep)
        assert "Arcus RWA MM 实盘复盘报告" in txt

    print("arcus_review.py --self-test PASSED")


def main() -> int:
    parser = argparse.ArgumentParser(description="Analyze Arcus RWA MM live ledger JSONL & stdout logs")
    parser.add_argument("--ledger", type=Path, action="append", default=[], help="Path to ledger_<env>.jsonl")
    parser.add_argument("--log", type=Path, action="append", default=[], help="Optional path to stdout/stderr live log")
    parser.add_argument("--since-hours", type=float, default=None, help="Only analyze last N hours relative to latest event")
    parser.add_argument("--json", action="store_true", help="Output JSON instead of formatted text")
    parser.add_argument("--self-test", action="store_true", help="Run built-in unit self-test")
    args = parser.parse_args()

    if args.self_test:
        run_self_test()
        return 0

    if not args.ledger and not args.log:
        default_ledger = Path("arcus-rwa-mm/logs/ledger_mainnet.jsonl")
        if default_ledger.exists():
            args.ledger = [default_ledger]
        else:
            parser.error("please specify --ledger <ledger_mainnet.jsonl> and/or --log <live.log>")

    events = parse_ledger_jsonl(args.ledger) if args.ledger else {
        "fill": [],
        "markout": [],
        "funding": [],
        "ledger_summary": [],
    }
    log_stats = parse_stdout_log(args.log) if args.log else None
    report = compute_report(events, log_stats, since_hours=args.since_hours)

    if args.json:
        print(json.dumps(report, indent=2, ensure_ascii=False))
    else:
        print(render_text_report(report))
    return 0


if __name__ == "__main__":
    sys.exit(main())
