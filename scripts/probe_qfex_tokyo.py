#!/usr/bin/env python3
"""东京节点 30 秒只读测速探针：测量到 QFEX 主网 REST + MDS WS + Trade 网关的真实延迟与 500ms Speed Bump 余量。

零外部依赖（纯 Python 3 标准库 + 内置最小 RFC6455 TLS WebSocket 客户端），
零写操作、无需 API Key / 私钥，不干扰同机任何在线实盘进程。

测量内容：
  1. REST `https://api.qfex.com/refdata` RTT 与活跃标的解析
  2. 交易网关 `trade.qfex.com:443` 连续 5 次纯 TCP RTT 与 TCP+TLS 握手耗时（零鉴权、零写单）
  3. 行情网关 `wss://mds.qfex.com` 30s 连续采样：WS Ping/Pong RTT、`level2` / `trade` 单向延迟 (recv - ex)、
     推送间隔与实时点差 (bps)
  4. 自动核算 `Lighter(2.84ms) + QFEX撤单单向` 相对 QFEX 500ms Taker Speed Bump 的安全余量

用法示例：
  python3 scripts/probe_qfex_tokyo.py --duration 30
  python3 scripts/probe_qfex_tokyo.py --symbols MSTR,NBIS,CRCL,INTC --duration 30
  python3 scripts/probe_qfex_tokyo.py --self-test
"""

from __future__ import annotations

import argparse
import base64
import datetime as dt
import json
import os
import socket
import ssl
import struct
import sys
import time
import urllib.parse
import urllib.request
from collections import defaultdict
from typing import Any, Dict, List, Optional, Tuple


DEFAULT_REFDATA_URL = "https://api.qfex.com/refdata"
DEFAULT_MDS_WS_URL = "wss://mds.qfex.com"
DEFAULT_TRADE_HOST = "trade.qfex.com"
DEFAULT_TRADE_PORT = 443
DEFAULT_SYMBOLS = "MSTR,NBIS,CRCL,INTC"
SPEED_BUMP_MS = 500.0
LIGHTER_TOKYO_ONE_WAY_MS = 2.84


def now_ms() -> float:
    return time.time() * 1000.0


def percentile(samples: List[float], q: float) -> Optional[float]:
    if not samples:
        return None
    s = sorted(samples)
    idx = int(round((len(s) - 1) * q))
    idx = max(0, min(len(s) - 1, idx))
    return s[idx]


def summarize(samples: List[float]) -> Dict[str, Any]:
    if not samples:
        return {"n": 0, "min": None, "p50": None, "p95": None, "p99": None, "max": None}
    s = sorted(samples)
    return {
        "n": len(s),
        "min": round(s[0], 2),
        "p50": round(percentile(s, 0.50) or 0.0, 2),
        "p95": round(percentile(s, 0.95) or 0.0, 2),
        "p99": round(percentile(s, 0.99) or 0.0, 2),
        "max": round(s[-1], 2),
    }


def normalize_epoch_ms(raw: Any) -> Optional[float]:
    """将 ISO8601 字符串或 s / ms / us / ns 数值统一归一化为 epoch milliseconds。"""
    if raw is None or isinstance(raw, bool) or raw == "":
        return None
    if isinstance(raw, str):
        s = raw.strip()
        if not s:
            return None
        try:
            val = float(s)
        except ValueError:
            try:
                parsed = dt.datetime.fromisoformat(s.replace("Z", "+00:00"))
                return parsed.timestamp() * 1000.0
            except ValueError:
                return None
    else:
        try:
            val = float(raw)
        except (TypeError, ValueError):
            return None
    if val <= 0:
        return None
    if val >= 1e17:  # nanoseconds
        return val / 1e6
    if val >= 1e14:  # microseconds
        return val / 1e3
    if val >= 1e11:  # milliseconds
        return val
    if val >= 1e9:   # seconds
        return val * 1e3
    return None


def extract_exchange_ts_ms(msg: Dict[str, Any]) -> Tuple[Optional[float], Optional[str]]:
    for key in ("timestamp", "ts", "time", "updatedAt", "createdAt", "t", "T"):
        if key in msg:
            ts = normalize_epoch_ms(msg.get(key))
            if ts is not None:
                return ts, key
    return None, None


def parse_levels(raw: Any) -> List[Tuple[float, float]]:
    if not isinstance(raw, list):
        return []
    out: List[Tuple[float, float]] = []
    for item in raw:
        try:
            if isinstance(item, dict):
                px = float(item.get("price") or item.get("px") or item.get("p") or 0.0)
                sz = float(item.get("quantity") or item.get("size") or item.get("sz") or item.get("q") or 0.0)
            elif isinstance(item, (list, tuple)) and len(item) >= 2:
                px = float(item[0])
                sz = float(item[1])
            else:
                continue
            if px > 0.0 and sz > 0.0:
                out.append((px, sz))
        except (TypeError, ValueError):
            continue
    return out


def resolve_qfex_symbols(raw_refdata: Any, targets: List[str]) -> Dict[str, str]:
    """返回 {raw_qfex_symbol: canonical_symbol}，例如 {'MSTR-USD': 'MSTR'}。"""
    items = (
        raw_refdata
        if isinstance(raw_refdata, list)
        else (
            raw_refdata.get("data")
            or raw_refdata.get("instruments")
            or raw_refdata.get("symbols")
            or []
        )
        if isinstance(raw_refdata, dict)
        else []
    )
    avail: Dict[str, str] = {}
    for x in items:
        if not isinstance(x, dict):
            continue
        sym = str(x.get("symbol") or x.get("name") or "").strip()
        if sym:
            avail[sym.upper()] = sym

    resolved: Dict[str, str] = {}
    for t in targets:
        u = t.strip().upper()
        if not u:
            continue
        base = u[:-4] if u.endswith("-USD") else u
        for cand in (f"{base}-USD", base, f"{base}-USD-PERP", f"{base}USD"):
            if cand in avail:
                resolved[avail[cand]] = base
                break
        else:
            resolved[f"{base}-USD"] = base
    return resolved


# ============== 最小 RFC6455 TLS WebSocket 客户端（纯标准库） ==============


def build_ws_client_frame(opcode: int, payload: bytes) -> bytes:
    mask_key = os.urandom(4)
    header = bytearray()
    header.append(0x80 | (opcode & 0x0F))
    length = len(payload)
    if length < 126:
        header.append(0x80 | length)
    elif length < 65536:
        header.append(0x80 | 126)
        header.extend(struct.pack("!H", length))
    else:
        header.append(0x80 | 127)
        header.extend(struct.pack("!Q", length))
    header.extend(mask_key)
    masked = bytes(b ^ mask_key[i & 3] for i, b in enumerate(payload))
    return bytes(header) + masked


class MinimalTlsWebSocket:
    def __init__(self, sock: ssl.SSLSocket, initial_buf: bytes = b"") -> None:
        self.sock = sock
        self.buf = bytearray(initial_buf)

    @classmethod
    def connect(
        cls, ws_url: str, timeout_secs: float = 10.0
    ) -> Tuple["MinimalTlsWebSocket", float, float, float]:
        parsed = urllib.parse.urlparse(ws_url)
        if parsed.scheme != "wss":
            raise ValueError(f"only wss:// is supported, got {ws_url}")
        host = parsed.hostname
        if not host:
            raise ValueError(f"invalid host in {ws_url}")
        port = parsed.port or 443
        path = parsed.path or "/"
        if parsed.query:
            path = f"{path}?{parsed.query}"

        t0 = time.perf_counter()
        raw_sock = socket.create_connection((host, port), timeout=timeout_secs)
        raw_sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        tcp_ms = (time.perf_counter() - t0) * 1000.0

        ctx = ssl.create_default_context()
        tls_sock = ctx.wrap_socket(raw_sock, server_hostname=host)
        tcp_tls_ms = (time.perf_counter() - t0) * 1000.0

        t_ws = time.perf_counter()
        sec_key = base64.b64encode(os.urandom(16)).decode("ascii")
        req = (
            f"GET {path} HTTP/1.1\r\n"
            f"Host: {host}\r\n"
            f"Upgrade: websocket\r\n"
            f"Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {sec_key}\r\n"
            f"Sec-WebSocket-Version: 13\r\n"
            f"User-Agent: fHFT-probe-qfex/0.1\r\n\r\n"
        ).encode("ascii")
        tls_sock.sendall(req)

        resp = bytearray()
        while b"\r\n\r\n" not in resp:
            chunk = tls_sock.recv(4096)
            if not chunk:
                raise ConnectionError("EOF during WebSocket HTTP upgrade")
            resp.extend(chunk)
        head_end = resp.index(b"\r\n\r\n")
        header_bytes = bytes(resp[:head_end])
        leftover = bytes(resp[head_end + 4 :])
        status_line = header_bytes.split(b"\r\n", 1)[0].decode("ascii", errors="replace")
        if " 101 " not in status_line:
            raise ConnectionError(f"WebSocket upgrade failed: {status_line}")
        ws_upgrade_ms = (time.perf_counter() - t_ws) * 1000.0

        return cls(tls_sock, leftover), tcp_ms, tcp_tls_ms, ws_upgrade_ms

    def settimeout(self, timeout_secs: float) -> None:
        self.sock.settimeout(timeout_secs)

    def send_text(self, text: str) -> None:
        self.sock.sendall(build_ws_client_frame(0x1, text.encode("utf-8")))

    def send_ping(self, payload: bytes = b"qfex") -> None:
        self.sock.sendall(build_ws_client_frame(0x9, payload))

    def send_pong(self, payload: bytes = b"") -> None:
        self.sock.sendall(build_ws_client_frame(0xA, payload))

    def close(self) -> None:
        try:
            self.sock.sendall(build_ws_client_frame(0x8, b""))
        except OSError:
            pass
        try:
            self.sock.close()
        except OSError:
            pass

    def _read_exact(self, n: int) -> bytes:
        while len(self.buf) < n:
            chunk = self.sock.recv(max(4096, n - len(self.buf)))
            if not chunk:
                raise EOFError("WebSocket closed by peer")
            self.buf.extend(chunk)
        out = bytes(self.buf[:n])
        del self.buf[:n]
        return out

    def recv_frame(self) -> Tuple[int, bytes]:
        frag_opcode: Optional[int] = None
        frag_chunks: List[bytes] = []
        while True:
            b1, b2 = self._read_exact(2)
            fin = (b1 & 0x80) != 0
            opcode = b1 & 0x0F
            masked = (b2 & 0x80) != 0
            length = b2 & 0x7F
            if length == 126:
                (length,) = struct.unpack("!H", self._read_exact(2))
            elif length == 127:
                (length,) = struct.unpack("!Q", self._read_exact(8))
            mask_key = self._read_exact(4) if masked else b""
            payload = self._read_exact(length)
            if masked:
                payload = bytes(b ^ mask_key[i & 3] for i, b in enumerate(payload))

            if opcode >= 0x8:
                return opcode, payload

            if opcode != 0x0:
                frag_opcode = opcode
                frag_chunks = [payload]
            else:
                frag_chunks.append(payload)

            if fin:
                return (frag_opcode if frag_opcode is not None else opcode), b"".join(frag_chunks)


def probe_tcp_tls_host(host: str, port: int = 443, rounds: int = 5, timeout_secs: float = 8.0) -> Dict[str, Any]:
    """对目标主机执行只读 TCP + TLS 建连测速（零应用层请求、零鉴权）。"""
    tcp_rtts: List[float] = []
    tls_rtts: List[float] = []
    ctx = ssl.create_default_context()
    resolved_ip: Optional[str] = None
    last_err: Optional[str] = None

    for _ in range(rounds):
        try:
            t0 = time.perf_counter()
            raw = socket.create_connection((host, port), timeout=timeout_secs)
            raw.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            tcp_ms = (time.perf_counter() - t0) * 1000.0
            resolved_ip = raw.getpeername()[0]
            tls_sock = ctx.wrap_socket(raw, server_hostname=host)
            tls_ms = (time.perf_counter() - t0) * 1000.0
            tls_sock.close()
            tcp_rtts.append(tcp_ms)
            tls_rtts.append(tls_ms)
        except Exception as e:
            last_err = str(e)
        time.sleep(0.15)

    return {
        "host": host,
        "ip": resolved_ip,
        "tcp_rtt_ms": summarize(tcp_rtts),
        "tcp_tls_ms": summarize(tls_rtts),
        "error": last_err if not tcp_rtts else None,
    }


def fetch_refdata(url: str, timeout_secs: float = 8.0) -> Tuple[Any, float]:
    req = urllib.request.Request(
        url, headers={"User-Agent": "fHFT-probe-qfex/0.1", "Accept": "application/json"}
    )
    t0 = time.perf_counter()
    with urllib.request.urlopen(req, timeout=timeout_secs) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    return data, (time.perf_counter() - t0) * 1000.0


def run_probe(
    refdata_url: str,
    mds_ws_url: str,
    trade_host: str,
    trade_port: int,
    target_symbols: List[str],
    duration_secs: float,
) -> Dict[str, Any]:
    ref_err: Optional[str] = None
    rest_rtt_ms: Optional[float] = None
    try:
        ref_data, rtt = fetch_refdata(refdata_url)
        rest_rtt_ms = round(rtt, 2)
        sym_map = resolve_qfex_symbols(ref_data, target_symbols)
    except Exception as e:
        ref_err = str(e)
        sym_map = {f"{s.strip().upper().removesuffix('-USD')}-USD": s.strip().upper().removesuffix("-USD") for s in target_symbols if s.strip()}

    trade_probe = probe_tcp_tls_host(trade_host, trade_port, rounds=5)

    ws, mds_tcp_ms, mds_tcp_tls_ms, mds_upgrade_ms = MinimalTlsWebSocket.connect(mds_ws_url)
    ws.settimeout(0.5)
    raw_syms = list(sym_map.keys())
    ws.send_text(json.dumps({"type": "subscribe", "channels": ["level2", "trade"], "symbols": raw_syms}))

    ws_ping_rtts: List[float] = []
    pending_ws_ping_t: Optional[float] = None
    one_way_all: List[float] = []
    one_way_by_sym: Dict[str, List[float]] = defaultdict(list)
    gap_by_sym: Dict[str, List[float]] = defaultdict(list)
    spread_bps_by_sym: Dict[str, List[float]] = defaultdict(list)
    last_l2_mono: Dict[str, float] = {}
    l2_counts: Dict[str, int] = defaultdict(int)
    trd_counts: Dict[str, int] = defaultdict(int)
    ts_field_seen: Optional[str] = None

    start_mono = time.perf_counter()
    deadline = start_mono + duration_secs
    next_ping_mono = start_mono + 1.0

    try:
        while time.perf_counter() < deadline:
            now_mono = time.perf_counter()
            if now_mono >= next_ping_mono:
                if pending_ws_ping_t is None:
                    pending_ws_ping_t = now_mono
                    ws.send_ping(b"qfex")
                next_ping_mono = now_mono + 2.0

            try:
                opcode, payload = ws.recv_frame()
            except socket.timeout:
                continue
            except EOFError:
                break

            recv_epoch_ms = now_ms()
            recv_mono = time.perf_counter()

            if opcode == 0x9:
                ws.send_pong(payload)
                continue
            if opcode == 0xA:
                if pending_ws_ping_t is not None:
                    ws_ping_rtts.append((recv_mono - pending_ws_ping_t) * 1000.0)
                    pending_ws_ping_t = None
                continue
            if opcode == 0x8:
                break
            if opcode != 0x1:
                continue

            try:
                msg = json.loads(payload.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                continue
            if not isinstance(msg, dict):
                continue

            mtype = str(msg.get("type") or msg.get("channel") or "")
            raw_sym = str(msg.get("symbol") or "")
            csym = sym_map.get(raw_sym)
            if not csym:
                continue

            if mtype == "level2":
                l2_counts[csym] += 1
                if csym in last_l2_mono:
                    gap_by_sym[csym].append((recv_mono - last_l2_mono[csym]) * 1000.0)
                last_l2_mono[csym] = recv_mono

                bids = parse_levels(msg.get("bids") or msg.get("bid"))
                asks = parse_levels(msg.get("asks") or msg.get("ask"))
                if bids and asks:
                    bb = max(p for p, _ in bids)
                    ba = min(p for p, _ in asks)
                    if ba > bb > 0:
                        mid = 0.5 * (bb + ba)
                        spread_bps_by_sym[csym].append((ba - bb) / mid * 10_000.0)

                ex_ts, hit_key = extract_exchange_ts_ms(msg)
                if ex_ts is not None:
                    ts_field_seen = ts_field_seen or hit_key
                    lag = recv_epoch_ms - ex_ts
                    one_way_all.append(lag)
                    one_way_by_sym[csym].append(lag)
            elif "trade" in mtype.lower():
                items = msg.get("trades") or msg.get("data") or [msg]
                if isinstance(items, dict):
                    items = [items]
                trd_counts[csym] += len(items)
    finally:
        ws.close()

    elapsed_secs = max(0.001, time.perf_counter() - start_mono)
    ws_ping_summary = summarize(ws_ping_rtts)
    ow_summary = summarize(one_way_all)

    # 估算撤单到达 QFEX 撮合引擎的单向耗时（trade.qfex.com TCP RTT / 2 优先，否则退回 MDS WS Ping / 2）
    trade_tcp_p50 = trade_probe["tcp_rtt_ms"]["p50"]
    mds_ping_p50 = ws_ping_summary["p50"]
    cancel_one_way_est = (
        round(trade_tcp_p50 / 2.0, 2)
        if trade_tcp_p50 is not None
        else (round(mds_ping_p50 / 2.0, 2) if mds_ping_p50 is not None else None)
    )
    if cancel_one_way_est is not None:
        total_react_ms = round(LIGHTER_TOKYO_ONE_WAY_MS + cancel_one_way_est, 2)
        headroom_ms = round(SPEED_BUMP_MS - total_react_ms, 2)
        if total_react_ms < 200.0:
            verdict = (
                f"GO (Lighter {LIGHTER_TOKYO_ONE_WAY_MS}ms + QFEX撤单单向~{cancel_one_way_est}ms = {total_react_ms}ms "
                f"vs 500ms Speed Bump，余量 +{headroom_ms}ms)"
            )
        elif total_react_ms <= 350.0:
            verdict = (
                f"BORDERLINE (总反应~{total_react_ms}ms vs 500ms Speed Bump，余量 +{headroom_ms}ms)"
            )
        else:
            verdict = (
                f"NO-GO (总反应~{total_react_ms}ms，相对 500ms Speed Bump 余量不足)"
            )
    else:
        total_react_ms = None
        headroom_ms = None
        verdict = "INSUFFICIENT_DATA"

    return {
        "elapsed_secs": round(elapsed_secs, 2),
        "rest_refdata_rtt_ms": rest_rtt_ms,
        "rest_refdata_err": ref_err,
        "resolved_symbols": sym_map,
        "trade_gateway": trade_probe,
        "mds_gateway": {
            "url": mds_ws_url,
            "tcp_ms": round(mds_tcp_ms, 2),
            "tcp_tls_ms": round(mds_tcp_tls_ms, 2),
            "ws_upgrade_ms": round(mds_upgrade_ms, 2),
            "ws_ping_rtt_ms": ws_ping_summary,
            "one_way_lag_ms_all": ow_summary,
            "ts_field_detected": ts_field_seen,
        },
        "by_symbol": {
            csym: {
                "l2_msgs": l2_counts[csym],
                "trd_msgs": trd_counts[csym],
                "one_way_lag_ms": summarize(one_way_by_sym[csym]),
                "l2_gap_ms": summarize(gap_by_sym[csym]),
                "spread_bps": summarize(spread_bps_by_sym[csym]),
            }
            for csym in sorted(set(sym_map.values()))
        },
        "speed_bump_budget": {
            "speed_bump_ms": SPEED_BUMP_MS,
            "lighter_tokyo_one_way_ms": LIGHTER_TOKYO_ONE_WAY_MS,
            "qfex_cancel_one_way_est_ms": cancel_one_way_est,
            "total_react_est_ms": total_react_ms,
            "headroom_ms": headroom_ms,
        },
        "verdict": verdict,
    }


def render_report(r: Dict[str, Any]) -> str:
    tg = r["trade_gateway"]
    mg = r["mds_gateway"]
    lines = [
        "=" * 74,
        "QFEX 主网东京节点 30s 只读延迟测速报告 (probe_qfex_tokyo.py)",
        "=" * 74,
        f"采样时长: {r['elapsed_secs']}s | 已解析标的: {r['resolved_symbols']}",
        f"REST /refdata RTT : {r['rest_refdata_rtt_ms']} ms" + (f" (err={r['rest_refdata_err']})" if r["rest_refdata_err"] else ""),
        f"Trade 网关 ({tg['host']} -> {tg['ip']}):",
        f"  TCP RTT  : n={tg['tcp_rtt_ms']['n']} P50={tg['tcp_rtt_ms']['p50']} ms | P95={tg['tcp_rtt_ms']['p95']} ms (min={tg['tcp_rtt_ms']['min']})",
        f"  TCP+TLS  : n={tg['tcp_tls_ms']['n']} P50={tg['tcp_tls_ms']['p50']} ms | P95={tg['tcp_tls_ms']['p95']} ms",
        f"MDS 行情网关 ({mg['url']}):",
        f"  建连     : TCP={mg['tcp_ms']} ms | TCP+TLS={mg['tcp_tls_ms']} ms | WS Upgrade={mg['ws_upgrade_ms']} ms",
        f"  WS Ping  : n={mg['ws_ping_rtt_ms']['n']} P50={mg['ws_ping_rtt_ms']['p50']} ms | P95={mg['ws_ping_rtt_ms']['p95']} ms | P99={mg['ws_ping_rtt_ms']['p99']} ms",
        f"  盘口单向 : n={mg['one_way_lag_ms_all']['n']} P50={mg['one_way_lag_ms_all']['p50']} ms | P95={mg['one_way_lag_ms_all']['p95']} ms (field={mg['ts_field_detected']})",
        "\n分标的 MDS 行情明细:",
    ]
    for sym, info in r["by_symbol"].items():
        ow = info["one_way_lag_ms"]
        gp = info["l2_gap_ms"]
        sp = info["spread_bps"]
        lines.append(
            f"  - {sym:<6} l2={info['l2_msgs']:<4} trd={info['trd_msgs']:<4} "
            f"| one_way P50={ow['p50']}ms | l2_gap P50={gp['p50']}ms "
            f"| spread P50={sp['p50']}bp"
        )
    lines.append(f"\n综合结论: {r['verdict']}")
    lines.append("=" * 74)
    return "\n".join(lines)


def run_self_test() -> None:
    ref = [{"symbol": "MSTR-USD"}, {"symbol": "NBIS-USD"}, {"symbol": "CRCL-USD"}]
    res = resolve_qfex_symbols(ref, ["MSTR", "NBIS-USD", "CRCL"])
    assert res == {"MSTR-USD": "MSTR", "NBIS-USD": "NBIS", "CRCL-USD": "CRCL"}

    assert normalize_epoch_ms("2026-12-11T14:30:00.500Z") is not None
    assert normalize_epoch_ms(1796980280123456) == 1796980280123.456
    lvls = parse_levels([["45.00", "10"], {"price": "45.01", "size": "5"}])
    assert lvls == [(45.0, 10.0), (45.01, 5.0)]
    frame = build_ws_client_frame(0x9, b"qfex")
    assert frame[0] == 0x89 and (frame[1] & 0x80) == 0x80
    print("probe_qfex_tokyo.py --self-test PASSED")


def main() -> int:
    parser = argparse.ArgumentParser(description="Read-only 30s Tokyo -> QFEX latency probe")
    parser.add_argument("--refdata-url", default=DEFAULT_REFDATA_URL)
    parser.add_argument("--mds-ws-url", default=DEFAULT_MDS_WS_URL)
    parser.add_argument("--trade-host", default=DEFAULT_TRADE_HOST)
    parser.add_argument("--trade-port", type=int, default=DEFAULT_TRADE_PORT)
    parser.add_argument("--symbols", default=DEFAULT_SYMBOLS)
    parser.add_argument("--duration", type=float, default=30.0)
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--self-test", action="store_true")
    args = parser.parse_args()

    if args.self_test:
        run_self_test()
        return 0

    syms = [s.strip() for s in args.symbols.split(",") if s.strip()]
    report = run_probe(
        args.refdata_url,
        args.mds_ws_url,
        args.trade_host,
        args.trade_port,
        syms,
        args.duration,
    )
    if args.json:
        print(json.dumps(report, indent=2, ensure_ascii=False))
    else:
        print(render_report(report))
    return 0


if __name__ == "__main__":
    sys.exit(main())
