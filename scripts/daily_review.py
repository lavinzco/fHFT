#!/usr/bin/env python3
"""
BulkHFT (bulk-us500-mm) 每日实盘复盘与分项归因脚本 (Scheme 1.5 / 1.6 完整配套版)

包含 4 项核心修正 + 分项归因增强：
1. 美东 America/New_York (2007+ 自动夏令时) 6 时段分类器（根治周一凌晨 HKT 误标美股正股 Bug）：
   - Weekend Closed (Fri 20:00 ET – Sun 18:00 ET；周一 00:00–05:00 HKT 准确归入此类)
   - US Open Hr (09:30-10:30 ET)
   - US Core (10:30-15:00 ET)
   - US Close (15:00-16:00 ET)
   - US After-hrs (16:00-20:00 ET)
   - Overnight/Asia-EU
2. daily_summary.csv 按 report_date 幂等 Upsert（原地更新并按日期排序，杜绝 cron 与人工巡检重复追加）。
3. 离线 --date / --skip-rest 起止快照匹配：兼容 daily_account_snapshots.jsonl、账本内嵌 AccountSnapshot
   事件与实盘日志 snapshot 行，精确拆解 Δtotal_margin / Δrealized_pnl / Δunrealized_pnl / Δfees / Δfunding。
4. 新增方案 1.5 / 1.6 监控计数：one_sided_cancel_count、lighter_ws_reconnect_count、
   bulk_ws_reconnect_count、quote_throttled_count。
"""

from __future__ import annotations

import argparse
import csv
import json
import statistics
import tempfile
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Dict, List, Optional, Tuple


SESSION_ORDER = [
    "US Open Hr (09:30-10:30 ET)",
    "US Core (10:30-15:00 ET)",
    "US Close (15:00-16:00 ET)",
    "US After-hrs (16:00-20:00 ET)",
    "Overnight/Asia-EU",
    "Weekend Closed",
]

CSV_COLUMNS = [
    "report_date",
    "fills_count",
    "maker_ratio_pct",
    "volume_usd",
    "buy_volume_usd",
    "sell_volume_usd",
    "mean_sc_bps",
    "mean_quote_sc_bps",
    "markout_1s_bps",
    "markout_5s_bps",
    "markout_30s_bps",
    "rtt_p50_ms",
    "rtt_p99_ms",
    "start_margin_usd",
    "end_margin_usd",
    "margin_delta_usd",
    "realized_pnl_delta_usd",
    "unrealized_pnl_delta_usd",
    "fees_delta_usd",
    "funding_delta_usd",
    "est_rebate_usd",
    "one_sided_cancel_count",
    "lighter_ws_reconnect_count",
    "bulk_ws_reconnect_count",
    "quote_throttled_count",
]


def is_us_eastern_dst(dt_utc: datetime) -> bool:
    """美国 2007+ 夏令时：3 月第 2 个周日 07:00 UTC 起至 11 月第 1 个周日 06:00 UTC 止为 EDT (UTC-4)"""
    u = dt_utc.astimezone(timezone.utc)
    year = u.year

    mar1 = datetime(year, 3, 1, tzinfo=timezone.utc)
    # Python weekday(): Mon=0 .. Sun=6 -> days_to_sun = (6 - weekday) % 7
    first_sun_mar = 1 + (6 - mar1.weekday()) % 7
    dst_start = datetime(year, 3, first_sun_mar + 7, 7, 0, 0, tzinfo=timezone.utc)

    nov1 = datetime(year, 11, 1, tzinfo=timezone.utc)
    first_sun_nov = 1 + (6 - nov1.weekday()) % 7
    dst_end = datetime(year, 11, first_sun_nov, 6, 0, 0, tzinfo=timezone.utc)

    return dst_start <= u < dst_end


def to_us_eastern(dt_utc: datetime) -> datetime:
    u = dt_utc.astimezone(timezone.utc)
    offset_hours = -4 if is_us_eastern_dst(u) else -5
    return u.astimezone(timezone(timedelta(hours=offset_hours)))


def classify_session_bucket(dt_utc: datetime) -> str:
    """按美东时间精确归类 6 大交易时段"""
    et = to_us_eastern(dt_utc)
    wd = et.weekday()  # Mon=0 .. Fri=4, Sat=5, Sun=6
    mins = et.hour * 60 + et.minute

    # 周五 20:00 ET 至 周日 18:00 ET 为周末休市（周一 00:00–05:00 HKT = 周日 11:00–16:00 EST -> Weekend Closed）
    if wd == 5:
        return "Weekend Closed"
    if wd == 4 and mins >= 20 * 60:
        return "Weekend Closed"
    if wd == 6 and mins < 18 * 60:
        return "Weekend Closed"

    if 0 <= wd <= 4:
        if 9 * 60 + 30 <= mins < 10 * 60 + 30:
            return "US Open Hr (09:30-10:30 ET)"
        if 10 * 60 + 30 <= mins < 15 * 60:
            return "US Core (10:30-15:00 ET)"
        if 15 * 60 <= mins < 16 * 60:
            return "US Close (15:00-16:00 ET)"
        if 16 * 60 <= mins < 20 * 60:
            return "US After-hrs (16:00-20:00 ET)"

    return "Overnight/Asia-EU"


def parse_iso_utc(ts_str: str) -> Optional[datetime]:
    if not ts_str:
        return None
    s = ts_str.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(s)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except ValueError:
        return None


def upsert_daily_summary_csv(csv_path: Path, row: Dict[str, object]) -> None:
    """按 report_date 幂等更新 daily_summary.csv，按日期升序原子写回"""
    existing_by_date: Dict[str, Dict[str, str]] = {}
    if csv_path.exists():
        with csv_path.open("r", encoding="utf-8", newline="") as fh:
            reader = csv.DictReader(fh)
            for r in reader:
                d = (r.get("report_date") or "").strip()
                if d:
                    existing_by_date[d] = {col: str(r.get(col, "")) for col in CSV_COLUMNS}

    report_date = str(row["report_date"]).strip()
    existing_by_date[report_date] = {col: str(row.get(col, "")) for col in CSV_COLUMNS}

    csv_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = csv_path.with_suffix(".csv.tmp")
    with tmp_path.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=CSV_COLUMNS)
        writer.writeheader()
        for d in sorted(existing_by_date.keys()):
            writer.writerow(existing_by_date[d])
    tmp_path.replace(csv_path)


def _extract_snapshot_dict(obj: dict) -> Optional[Tuple[datetime, Dict[str, float]]]:
    ts = (
        parse_iso_utc(str(obj.get("ts_utc") or obj.get("timestamp") or obj.get("ts") or ""))
    )
    if ts is None:
        return None

    # 兼容新 DualLedger::AccountSnapshot、daily_account_snapshots.jsonl 及 tracing JSON 日志行
    fields = obj.get("fields") if isinstance(obj.get("fields"), dict) else obj
    margin = obj.get("margin") if isinstance(obj.get("margin"), dict) else fields

    tm = margin.get("total_margin", margin.get("totalMargin"))
    if tm is None:
        return None
    try:
        snap = {
            "total_margin": float(tm),
            "realized_pnl": float(margin.get("realized_pnl", margin.get("realizedPnl", 0.0)) or 0.0),
            "unrealized_pnl": float(margin.get("unrealized_pnl", margin.get("unrealizedPnl", 0.0)) or 0.0),
            "fees": float(margin.get("fees", 0.0) or 0.0),
            "funding": float(margin.get("funding", 0.0) or 0.0),
        }
        return ts, snap
    except (TypeError, ValueError):
        return None


def match_start_end_snapshots(
    snapshots: List[Tuple[datetime, Dict[str, float]]],
    start_ts: datetime,
    end_ts: datetime,
) -> Tuple[Optional[Dict[str, float]], Optional[Dict[str, float]]]:
    if not snapshots:
        return None, None
    ordered = sorted(snapshots, key=lambda x: x[0])
    # 在窗口附近匹配最接近 start_ts 与 end_ts 的不同快照
    in_window = [x for x in ordered if (start_ts - timedelta(hours=2)) <= x[0] <= (end_ts + timedelta(hours=2))]
    pool = in_window if in_window else ordered
    start_snap = min(pool, key=lambda x: abs((x[0] - start_ts).total_seconds()))[1]
    end_snap = min(pool, key=lambda x: abs((x[0] - end_ts).total_seconds()))[1]
    return start_snap, end_snap


def parse_live_logs(log_paths: List[Path], start_ts: datetime, end_ts: datetime) -> Tuple[Dict[str, int], List[Tuple[datetime, Dict[str, float]]]]:
    counts = {
        "one_sided_cancel_count": 0,
        "event_fast_cancel_count": 0,
        "lighter_ws_reconnect_count": 0,
        "bulk_ws_reconnect_count": 0,
        "quote_throttled_count": 0,
    }
    log_snaps: List[Tuple[datetime, Dict[str, float]]] = []

    for lp in log_paths:
        if not lp.exists():
            continue
        with lp.open("r", encoding="utf-8", errors="replace") as fh:
            for line in fh:
                s = line.strip()
                if not s:
                    continue
                ts: Optional[datetime] = None
                obj: Optional[dict] = None
                if s.startswith("{"):
                    try:
                        obj = json.loads(s)
                        ts = parse_iso_utc(str(obj.get("timestamp") or obj.get("ts_utc") or ""))
                    except json.JSONDecodeError:
                        obj = None

                if ts is not None and not (start_ts <= ts <= end_ts):
                    continue

                if "triggering one-sided REST toxicity cancel" in s:
                    counts["one_sided_cancel_count"] += 1
                if (
                    "event_naked_" in s
                    or "event_trade_sweep_" in s
                    or "event_extreme_obi_" in s
                    or "event_vol_jump_fast_cancel" in s
                ):
                    counts["event_fast_cancel_count"] += 1
                if "Lighter ref WS" in s and (
                    "disconnected" in s
                    or "closed" in s
                    or "EOF" in s
                    or "idle timeout" in s
                    or "connect failed" in s
                    or "reconnected after disconnect" in s
                ):
                    counts["lighter_ws_reconnect_count"] += 1
                if ("BULK WS" in s or "BULK production WS" in s) and (
                    "disconnected" in s
                    or "closed" in s
                    or "EOF" in s
                    or "read error" in s
                    or "connect failed" in s
                ):
                    counts["bulk_ws_reconnect_count"] += 1
                if "quote token bucket throttled" in s:
                    counts["quote_throttled_count"] += 1

                if obj is not None and "inventory synced from account snapshot" in s:
                    extracted = _extract_snapshot_dict(obj)
                    if extracted is not None:
                        log_snaps.append(extracted)

    return counts, log_snaps


def _fmt_bps(vals: List[float]) -> str:
    return f"{statistics.mean(vals):+.3f}" if vals else "   n/a"


def _summarize_fill_bucket(
    bucket_fills: List[dict],
    markout_by_trade: Dict[str, Dict[int, float]],
) -> str:
    n = len(bucket_fills)
    notional = sum(float(f["price"]) * abs(float(f["size"])) for f in bucket_fills)
    scs = [float(f["spread_capture_bps"]) for f in bucket_fills if f.get("spread_capture_bps") is not None]
    qscs = [
        float(f["quote_spread_capture_bps"])
        for f in bucket_fills
        if f.get("quote_spread_capture_bps") is not None
    ]
    m1s: List[float] = []
    m5s: List[float] = []
    m30s: List[float] = []
    pnl30_usd = 0.0
    for f in bucket_fills:
        tid = str(f.get("trade_id") or "")
        mo = markout_by_trade.get(tid, {})
        if 1 in mo:
            m1s.append(mo[1])
        if 5 in mo:
            m5s.append(mo[5])
        if 30 in mo:
            m30s.append(mo[30])
            pnl30_usd += float(f["price"]) * abs(float(f["size"])) * mo[30] / 10_000.0
    return (
        f"N={n:<4} Vol=${notional:<9.2f} "
        f"SC={_fmt_bps(scs)} QSC={_fmt_bps(qscs)} "
        f"M1={_fmt_bps(m1s)} M5={_fmt_bps(m5s)} M30={_fmt_bps(m30s)} "
        f"PnL30=${pnl30_usd:+.3f}"
    )


def format_microstructure_attribution(
    fills: List[dict],
    markout_by_trade: Dict[str, Dict[int, float]],
) -> List[str]:
    """Phase 1 8 维微观结构 Markout 归因分桶表（自动兼容旧日志，无新字段时安静跳过）"""
    if not fills:
        return []

    def _dir(f: dict) -> float:
        return 1.0 if f.get("is_buy") else -1.0

    sections: List[Tuple[str, List[Tuple[str, List[dict]]]]] = []

    role_fills = [f for f in fills if f.get("is_reducing") is not None]
    if role_fills:
        sections.append(
            (
                "Position Role (Entry vs Exit)",
                [
                    ("Entry (Increasing)", [f for f in role_fills if not f["is_reducing"]]),
                    ("Exit (Reducing)", [f for f in role_fills if f["is_reducing"]]),
                ],
            )
        )

    jump_fills = [f for f in fills if f.get("was_1tick_improved") is not None]
    if jump_fills:
        sections.append(
            (
                "1-Tick Queue Jump",
                [
                    ("1-Tick Improved", [f for f in jump_fills if f["was_1tick_improved"]]),
                    ("Normal BBO", [f for f in jump_fills if not f["was_1tick_improved"]]),
                ],
            )
        )

    age_fills = [f for f in fills if f.get("order_age_ms") is not None]
    if age_fills:
        sections.append(
            (
                "Order Resting Age",
                [
                    ("Age < 2s", [f for f in age_fills if float(f["order_age_ms"]) < 2000.0]),
                    (
                        "Age 2s-15s",
                        [f for f in age_fills if 2000.0 <= float(f["order_age_ms"]) < 15000.0],
                    ),
                    ("Age >= 15s", [f for f in age_fills if float(f["order_age_ms"]) >= 15000.0]),
                ],
            )
        )

    res_fills = [f for f in fills if f.get("ref_residual_bps") is not None]
    if res_fills:
        sections.append(
            (
                "Lighter Residual (Signed: <0 Adverse)",
                [
                    (
                        "Adverse (< -0.35 bps)",
                        [f for f in res_fills if _dir(f) * float(f["ref_residual_bps"]) < -0.35],
                    ),
                    (
                        "Neutral [-0.35,+0.35]",
                        [
                            f
                            for f in res_fills
                            if -0.35 <= _dir(f) * float(f["ref_residual_bps"]) <= 0.35
                        ],
                    ),
                    (
                        "Favorable (> +0.35)",
                        [f for f in res_fills if _dir(f) * float(f["ref_residual_bps"]) > 0.35],
                    ),
                ],
            )
        )

    l200_fills = [f for f in fills if f.get("lighter_200ms_ret_bps") is not None]
    if l200_fills:
        sections.append(
            (
                "Lighter 200ms Ret (Signed: <0 Adverse)",
                [
                    (
                        "Adverse (< -0.50 bps)",
                        [
                            f
                            for f in l200_fills
                            if _dir(f) * float(f["lighter_200ms_ret_bps"]) < -0.50
                        ],
                    ),
                    (
                        "Quiet [-0.50, +0.50]",
                        [
                            f
                            for f in l200_fills
                            if -0.50 <= _dir(f) * float(f["lighter_200ms_ret_bps"]) <= 0.50
                        ],
                    ),
                    (
                        "Favorable (> +0.50)",
                        [
                            f
                            for f in l200_fills
                            if _dir(f) * float(f["lighter_200ms_ret_bps"]) > 0.50
                        ],
                    ),
                ],
            )
        )

    obi_fills = [f for f in fills if f.get("weighted_obi") is not None]
    if obi_fills:
        sections.append(
            (
                "Weighted OBI (Signed: <0 Adverse)",
                [
                    (
                        "Adverse (< -0.40)",
                        [f for f in obi_fills if _dir(f) * float(f["weighted_obi"]) < -0.40],
                    ),
                    (
                        "Neutral [-0.40,+0.40]",
                        [
                            f
                            for f in obi_fills
                            if -0.40 <= _dir(f) * float(f["weighted_obi"]) <= 0.40
                        ],
                    ),
                    (
                        "Favorable (> +0.40)",
                        [f for f in obi_fills if _dir(f) * float(f["weighted_obi"]) > 0.40],
                    ),
                ],
            )
        )

    l1_fills = [f for f in fills if f.get("l1_ext_notional_usd") is not None]
    if l1_fills:
        sections.append(
            (
                "L1 External Depth (Filled Side)",
                [
                    (
                        "Thin (< $25k)",
                        [f for f in l1_fills if float(f["l1_ext_notional_usd"]) < 25_000.0],
                    ),
                    (
                        "Mid ($25k-$100k)",
                        [
                            f
                            for f in l1_fills
                            if 25_000.0 <= float(f["l1_ext_notional_usd"]) < 100_000.0
                        ],
                    ),
                    (
                        "Deep (>= $100k)",
                        [f for f in l1_fills if float(f["l1_ext_notional_usd"]) >= 100_000.0],
                    ),
                ],
            )
        )

    thr_fills = [f for f in fills if f.get("throttled_recently") is not None]
    if thr_fills:
        sections.append(
            (
                "Token-Bucket Throttle Window (<=2s)",
                [
                    ("Throttled (<=2s)", [f for f in thr_fills if f["throttled_recently"]]),
                    ("Unthrottled", [f for f in thr_fills if not f["throttled_recently"]]),
                ],
            )
        )

    if not sections:
        return []

    out = ["", "--- Microstructure Markout Attribution (Phase 1) ---"]
    for title, buckets in sections:
        out.append(f"  [{title}]")
        for label, bf in buckets:
            if not bf:
                continue
            out.append(f"    {label:<24} {_summarize_fill_bucket(bf, markout_by_trade)}")
    return out


def review_day(
    ledger_dir: Path,
    report_date: str,
    live_logs: List[Path],
    snapshots_file: Optional[Path] = None,
) -> Tuple[Dict[str, object], str]:
    day_dt = datetime.strptime(report_date, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    start_ts = day_dt
    end_ts = day_dt + timedelta(days=1) - timedelta(microseconds=1)

    compact_date = report_date.replace("-", "")
    ledger_file = ledger_dir / f"bulk_us500_{compact_date}.jsonl"

    fills: List[dict] = []
    markouts: Dict[int, List[float]] = {1: [], 5: [], 30: []}
    markout_by_trade: Dict[str, Dict[int, float]] = defaultdict(dict)
    rtts_p50: List[float] = []
    rtts_p99: List[float] = []
    snapshots: List[Tuple[datetime, Dict[str, float]]] = []

    if ledger_file.exists():
        with ledger_file.open("r", encoding="utf-8", errors="replace") as fh:
            for line in fh:
                s = line.strip()
                if not s.startswith("{"):
                    continue
                try:
                    ev = json.loads(s)
                except json.JSONDecodeError:
                    continue
                kind = ev.get("event")
                if kind == "Fill":
                    fills.append(ev)
                elif kind == "Markout":
                    h = int(ev.get("horizon_secs") or 0)
                    if h in markouts and ev.get("markout_bps") is not None:
                        val = float(ev["markout_bps"])
                        markouts[h].append(val)
                        tid = str(ev.get("trade_id") or "")
                        if tid:
                            markout_by_trade[tid][h] = val
                elif kind == "LatencySnapshot":
                    if ev.get("p50_ms") is not None:
                        rtts_p50.append(float(ev["p50_ms"]))
                    if ev.get("p99_ms") is not None:
                        rtts_p99.append(float(ev["p99_ms"]))
                elif kind == "AccountSnapshot":
                    ext = _extract_snapshot_dict(ev)
                    if ext is not None:
                        snapshots.append(ext)

    snap_jsonl = snapshots_file or (ledger_dir / "daily_account_snapshots.jsonl")
    if snap_jsonl.exists():
        with snap_jsonl.open("r", encoding="utf-8", errors="replace") as fh:
            for line in fh:
                s = line.strip()
                if not s.startswith("{"):
                    continue
                try:
                    obj = json.loads(s)
                except json.JSONDecodeError:
                    continue
                ext = _extract_snapshot_dict(obj)
                if ext is not None:
                    snapshots.append(ext)

    log_counts, log_snaps = parse_live_logs(live_logs, start_ts, end_ts)
    snapshots.extend(log_snaps)

    start_snap, end_snap = match_start_end_snapshots(snapshots, start_ts, end_ts)

    n_fills = len(fills)
    maker_cnt = sum(1 for f in fills if f.get("maker"))
    buy_vol = sum(float(f["price"]) * abs(float(f["size"])) for f in fills if f.get("is_buy"))
    sell_vol = sum(float(f["price"]) * abs(float(f["size"])) for f in fills if not f.get("is_buy"))
    tot_vol = buy_vol + sell_vol
    scs = [float(f["spread_capture_bps"]) for f in fills if f.get("spread_capture_bps") is not None]
    qscs = [float(f["quote_spread_capture_bps"]) for f in fills if f.get("quote_spread_capture_bps") is not None]
    est_rebate = sum(float(f.get("est_rebate_usd") or 0.0) for f in fills)

    by_session: Dict[str, List[dict]] = defaultdict(list)
    for f in fills:
        dt = parse_iso_utc(str(f.get("ts_utc") or ""))
        bucket = classify_session_bucket(dt) if dt else "Overnight/Asia-EU"
        by_session[bucket].append(f)

    def _fmt_opt(v: Optional[float], prec: int = 4) -> str:
        return f"{v:.{prec}f}" if v is not None else ""

    s_margin = start_snap["total_margin"] if start_snap else None
    e_margin = end_snap["total_margin"] if end_snap else None
    d_margin = (e_margin - s_margin) if (s_margin is not None and e_margin is not None) else None
    d_rpnl = (end_snap["realized_pnl"] - start_snap["realized_pnl"]) if (start_snap and end_snap) else None
    d_upnl = (end_snap["unrealized_pnl"] - start_snap["unrealized_pnl"]) if (start_snap and end_snap) else None
    d_fees = (end_snap["fees"] - start_snap["fees"]) if (start_snap and end_snap) else None
    d_fund = (end_snap["funding"] - start_snap["funding"]) if (start_snap and end_snap) else None

    row: Dict[str, object] = {
        "report_date": report_date,
        "fills_count": n_fills,
        "maker_ratio_pct": f"{(100.0 * maker_cnt / n_fills):.1f}" if n_fills else "0.0",
        "volume_usd": f"{tot_vol:.2f}",
        "buy_volume_usd": f"{buy_vol:.2f}",
        "sell_volume_usd": f"{sell_vol:.2f}",
        "mean_sc_bps": f"{statistics.mean(scs):.3f}" if scs else "0.000",
        "mean_quote_sc_bps": f"{statistics.mean(qscs):.3f}" if qscs else "",
        "markout_1s_bps": f"{statistics.mean(markouts[1]):.3f}" if markouts[1] else "",
        "markout_5s_bps": f"{statistics.mean(markouts[5]):.3f}" if markouts[5] else "",
        "markout_30s_bps": f"{statistics.mean(markouts[30]):.3f}" if markouts[30] else "",
        "rtt_p50_ms": f"{statistics.median(rtts_p50):.2f}" if rtts_p50 else "",
        "rtt_p99_ms": f"{max(rtts_p99):.2f}" if rtts_p99 else "",
        "start_margin_usd": _fmt_opt(s_margin, 6),
        "end_margin_usd": _fmt_opt(e_margin, 6),
        "margin_delta_usd": _fmt_opt(d_margin, 6),
        "realized_pnl_delta_usd": _fmt_opt(d_rpnl, 6),
        "unrealized_pnl_delta_usd": _fmt_opt(d_upnl, 6),
        "fees_delta_usd": _fmt_opt(d_fees, 6),
        "funding_delta_usd": _fmt_opt(d_fund, 6),
        "est_rebate_usd": f"{est_rebate:.6f}",
        **log_counts,
    }

    lines = [
        f"=== BulkHFT US500-USD Daily Review ({report_date}) ===",
        f"Fills: {n_fills} (Maker {row['maker_ratio_pct']}%) | Volume: ${row['volume_usd']} (B ${row['buy_volume_usd']} / S ${row['sell_volume_usd']})",
        f"SC (fill/quote): {row['mean_sc_bps']} / {row['mean_quote_sc_bps'] or 'n/a'} bps | Markout 1s/5s/30s: {row['markout_1s_bps'] or 'n/a'} / {row['markout_5s_bps'] or 'n/a'} / {row['markout_30s_bps'] or 'n/a'} bps",
        f"Equity Δ: {row['margin_delta_usd'] or 'n/a'} USD (start={row['start_margin_usd'] or 'n/a'} -> end={row['end_margin_usd'] or 'n/a'})",
        f"Attribution Δ: realized={row['realized_pnl_delta_usd'] or 'n/a'} | unrealized={row['unrealized_pnl_delta_usd'] or 'n/a'} | fees={row['fees_delta_usd'] or 'n/a'} | funding={row['funding_delta_usd'] or 'n/a'} | est_rebate=+${row['est_rebate_usd']}",
        f"Guards: one_sided_cancel={log_counts['one_sided_cancel_count']} (event_fast={log_counts['event_fast_cancel_count']}) | lighter_ws_reconnect={log_counts['lighter_ws_reconnect_count']} | bulk_ws_reconnect={log_counts['bulk_ws_reconnect_count']} | quote_throttled={log_counts['quote_throttled_count']}",
        "",
        "--- Session Breakdown (America/New_York DST-aware) ---",
    ]
    for b in SESSION_ORDER:
        bf = by_session.get(b, [])
        if not bf:
            continue
        lines.append(f"  {b:<30} {_summarize_fill_bucket(bf, markout_by_trade)}")

    lines.extend(format_microstructure_attribution(fills, markout_by_trade))

    return row, "\n".join(lines) + "\n"


def _run_self_test() -> None:
    # 1. 验证周一 02:00 HKT (周日 18:00 UTC = 周日 13:00 EST) -> Weekend Closed（绝不误标为美股周一交易时段）
    mon_02_hkt_utc = datetime(2026, 12, 6, 18, 0, tzinfo=timezone.utc)
    assert classify_session_bucket(mon_02_hkt_utc) == "Weekend Closed"

    # 2. 验证冬令时 vs 夏令时美股开盘首小时 (09:30-10:30 ET)
    assert classify_session_bucket(datetime(2026, 12, 7, 14, 45, tzinfo=timezone.utc)) == "US Open Hr (09:30-10:30 ET)"
    assert classify_session_bucket(datetime(2026, 7, 6, 13, 45, tzinfo=timezone.utc)) == "US Open Hr (09:30-10:30 ET)"
    assert classify_session_bucket(datetime(2026, 12, 8, 5, 21, tzinfo=timezone.utc)) == "Overnight/Asia-EU"

    # 3. 验证幂等 Upsert + 离线快照 Δ 归因 + 方案 1.5 监控计数
    with tempfile.TemporaryDirectory() as td:
        tdir = Path(td)
        ledger = tdir / "bulk_us500_20261208.jsonl"
        ledger.write_text(
            "\n".join(
                [
                    json.dumps(
                        {
                            "event": "AccountSnapshot",
                            "ts_utc": "2026-12-08T05:11:12Z",
                            "total_margin": 287.923413,
                            "realized_pnl": 1.000000,
                            "unrealized_pnl": 0.0,
                            "fees": 0.0,
                            "funding": -0.050000,
                        }
                    ),
                    json.dumps(
                        {
                            "event": "Fill",
                            "ts_utc": "2026-12-08T05:21:52Z",
                            "trade_id": "t_phase1_1",
                            "is_buy": True,
                            "maker": True,
                            "price": 7243.821,
                            "size": 0.00828293,
                            "spread_capture_bps": 0.279,
                            "quote_spread_capture_bps": 0.285,
                            "est_rebate_usd": 0.003,
                            "ref_residual_bps": -0.65,
                            "lighter_200ms_ret_bps": -0.80,
                            "lighter_1000ms_ret_bps": -1.10,
                            "weighted_obi": -0.55,
                            "l1_ext_notional_usd": 18500.0,
                            "order_age_ms": 4200,
                            "is_reducing": False,
                            "was_1tick_improved": False,
                            "throttled_recently": True,
                        }
                    ),
                    json.dumps(
                        {
                            "event": "Markout",
                            "ts_utc": "2026-12-08T05:22:22Z",
                            "trade_id": "t_phase1_1",
                            "horizon_secs": 30,
                            "fill_px": 7243.821,
                            "ref_mid": 7242.90,
                            "markout_bps": -1.271,
                        }
                    ),
                    json.dumps(
                        {
                            "event": "AccountSnapshot",
                            "ts_utc": "2026-12-08T10:07:43Z",
                            "total_margin": 287.781537,
                            "realized_pnl": 0.868124,
                            "unrealized_pnl": 0.0,
                            "fees": 0.0,
                            "funding": -0.060000,
                        }
                    ),
                ]
            )
            + "\n",
            encoding="utf-8",
        )
        live_log = tdir / "bulk_live.log"
        live_log.write_text(
            '{"timestamp":"2026-12-08T06:00:00Z","level":"WARN","message":"triggering one-sided REST toxicity cancel"}\n'
            '{"timestamp":"2026-12-08T07:00:00Z","level":"WARN","message":"Lighter ref WS idle timeout; reconnecting"}\n'
            '{"timestamp":"2026-12-08T09:10:00Z","level":"WARN","message":"quote token bucket throttled, skipping cycle"}\n',
            encoding="utf-8",
        )
        csv_out = tdir / "daily_summary.csv"
        row, txt = review_day(tdir, "2026-12-08", [live_log])
        upsert_daily_summary_csv(csv_out, row)
        upsert_daily_summary_csv(csv_out, row)  # 二次写入必须原地更新而非重复追加！

        lines = csv_out.read_text(encoding="utf-8").strip().splitlines()
        assert len(lines) == 2, f"expected header + 1 upserted row, got {len(lines)}"
        assert row["one_sided_cancel_count"] == 1
        assert row["lighter_ws_reconnect_count"] == 1
        assert row["quote_throttled_count"] == 1
        assert abs(float(str(row["margin_delta_usd"])) - (-0.141876)) < 1e-6
        assert "Overnight/Asia-EU" in txt
        assert "Microstructure Markout Attribution (Phase 1)" in txt
        assert "Entry (Increasing)" in txt
        assert "Throttled (<=2s)" in txt
        assert "Thin (< $25k)" in txt

    print("[SELF-TEST PASS] daily_review.py DST buckets, idempotent CSV upsert, snapshot Δ, and Phase 1 attribution verified")


def main() -> int:
    ap = argparse.ArgumentParser(description="BulkHFT US500-USD Daily Review & Attribution")
    ap.add_argument("--ledger-dir", default="bulk-us500-mm/logs", help="Directory containing bulk_us500_YYYYMMDD.jsonl")
    ap.add_argument("--date", help="Target UTC date YYYY-MM-DD (defaults to today UTC)")
    ap.add_argument("--live-log", action="append", default=[], help="Live log path(s) for guard event counting")
    ap.add_argument("--skip-rest", action="store_true", help="Offline mode using recorded snapshots only")
    ap.add_argument("--write-report", action="store_true", help="Write daily_report_YYYYMMDD.txt and upsert daily_summary.csv")
    ap.add_argument("--self-test", action="store_true", help="Run built-in unit self-tests")
    args = ap.parse_args()

    if args.self_test:
        _run_self_test()
        return 0

    report_date = args.date or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    ldir = Path(args.ledger_dir)
    logs = [Path(p) for p in args.live_log]
    row, report_txt = review_day(ldir, report_date, logs)
    print(report_txt)

    if args.write_report:
        compact = report_date.replace("-", "")
        (ldir / f"daily_report_{compact}.txt").write_text(report_txt, encoding="utf-8")
        upsert_daily_summary_csv(ldir / "daily_summary.csv", row)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
