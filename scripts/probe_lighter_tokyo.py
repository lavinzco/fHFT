#!/usr/bin/env python3
"""东京节点只读测速探针：测量到 Lighter 主网 REST + WS 盘口真实单向延迟 (recv - ex)。

零外部依赖（纯 Python 3 标准库 + 内置最小 RFC6455 TLS WebSocket 客户端），
零写操作、无需 API Key / 私钥，不干扰同机任何在线实盘进程。

判定标准（对照东京 Arcus WS 单向 P50 9.54 ms / BULK l2Delta P50 6.91 ms）：
  - 单向 P50 < 40 ms   : GO（立刻接入 arcus-rwa-mm 与 BULK 组成双快锚 OR 撤单）
  - 40 <= P50 <= 80 ms : BORDERLINE（需结合 RTH 盘中双录验证净先手）
  - 单向 P50 > 80 ms   : NO-GO（落后于东京 Arcus，仅可作辅助参考，不做毫秒撤单锚）

用法示例：
  python3 scripts/probe_lighter_tokyo.py --duration 60
  python3 scripts/probe_lighter_tokyo.py --symbols CRCL,MSTR,NVDA,INTC,NBIS --duration 60
  python3 scripts/probe_lighter_tokyo.py --self-test
"""

from __future__ import annotations

import argparse
import base64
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


DEFAULT_REST_URL = "https://mainnet.zklighter.elliot.ai/api/v1/orderBookDetails"
DEFAULT_WS_URL = "wss://mainnet.zklighter.elliot.ai/stream"
DEFAULT_SYMBOLS = "CRCL,MSTR,NVDA,INTC,NBIS,US500"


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
    """将 s / ms / us / ns 统一归一化为 epoch milliseconds。"""
    if raw is None or isinstance(raw, bool):
        return None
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
    """从 Lighter WS 推送帧中提取交易所时间戳（ms）及命中的字段名。"""
    for key in ("timestamp", "ts", "time", "created_at", "updated_at"):
        if key in msg:
            ts = normalize_epoch_ms(msg.get(key))
            if ts is not None:
                return ts, key
    ob = msg.get("order_book")
    if isinstance(ob, dict):
        for key in ("timestamp", "ts", "time", "updated_at"):
            if key in ob:
                ts = normalize_epoch_ms(ob.get(key))
                if ts is not None:
                    return ts, f"order_book.{key}"
    return None, None


def resolve_lighter_markets(
    raw_details: Dict[str, Any], target_symbols: List[str]
) -> Dict[str, int]:
    """从 /api/v1/orderBookDetails 动态解析活跃 market_id（兼容 CRCL / CRCL-USD）。"""
    details = raw_details.get("order_book_details")
    if not isinstance(details, list):
        raise ValueError("missing order_book_details array in Lighter REST response")

    active_by_upper: Dict[str, int] = {}
    for item in details:
        if not isinstance(item, dict):
            continue
        status = str(item.get("status", "active")).lower()
        if status != "active":
            continue
        sym = str(item.get("symbol", "")).strip().upper()
        mid = item.get("market_id")
        if sym and isinstance(mid, int):
            active_by_upper[sym] = mid

    resolved: Dict[str, int] = {}
    for target in target_symbols:
        t = target.strip().upper()
        if not t:
            continue
        candidates = [t]
        if t.endswith("-USD"):
            candidates.append(t[:-4])
        else:
            candidates.append(f"{t}-USD")
        for c in candidates:
            if c in active_by_upper:
                resolved[c] = active_by_upper[c]
                break
    return resolved


# ============== 最小 RFC6455 TLS WebSocket 客户端（纯标准库） ==============


def build_ws_client_frame(opcode: int, payload: bytes) -> bytes:
    """编码客户端掩码帧（RFC6455 要求客户端发出的所有帧必须 masked）。"""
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
    def connect(cls, ws_url: str, timeout_secs: float = 10.0) -> Tuple["MinimalTlsWebSocket", float, float]:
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
            f"User-Agent: fHFT-probe-lighter/0.1\r\n\r\n"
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

        return cls(tls_sock, leftover), tcp_tls_ms, ws_upgrade_ms

    def settimeout(self, timeout_secs: float) -> None:
        self.sock.settimeout(timeout_secs)

    def send_text(self, text: str) -> None:
        self.sock.sendall(build_ws_client_frame(0x1, text.encode("utf-8")))

    def send_ping(self, payload: bytes = b"ping") -> None:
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
        """读取完整消息（自动拼接分片帧），返回 (opcode, payload)。"""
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

            # 控制帧可直接返回
            if opcode >= 0x8:
                return opcode, payload

            if opcode != 0x0:
                frag_opcode = opcode
                frag_chunks = [payload]
            else:
                frag_chunks.append(payload)

            if fin:
                return (frag_opcode if frag_opcode is not None else opcode), b"".join(frag_chunks)


def fetch_rest_details(rest_url: str, timeout_secs: float = 10.0) -> Tuple[Dict[str, Any], float]:
    req = urllib.request.Request(
        rest_url,
        headers={"User-Agent": "fHFT-probe-lighter/0.1", "Accept": "application/json"},
    )
    t0 = time.perf_counter()
    with urllib.request.urlopen(req, timeout=timeout_secs) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    rtt_ms = (time.perf_counter() - t0) * 1000.0
    return data, rtt_ms


def run_probe(rest_url: str, ws_url: str, target_symbols: List[str], duration_secs: float) -> Dict[str, Any]:
    raw_details, rest_rtt_ms = fetch_rest_details(rest_url)
    markets = resolve_lighter_markets(raw_details, target_symbols)
    if not markets:
        raise RuntimeError(f"none of {target_symbols} found active in {rest_url}")

    id_to_sym = {mid: sym for sym, mid in markets.items()}
    ws, tcp_tls_ms, ws_upgrade_ms = MinimalTlsWebSocket.connect(ws_url)
    ws.settimeout(0.5)

    for sym, mid in markets.items():
        ws.send_text(json.dumps({"type": "subscribe", "channel": f"order_book/{mid}"}))

    app_ping_rtts: List[float] = []
    ws_ping_rtts: List[float] = []
    pending_app_ping_t: Optional[float] = None
    pending_ws_ping_t: Optional[float] = None

    one_way_all: List[float] = []
    one_way_by_sym: Dict[str, List[float]] = defaultdict(list)
    inter_arrival_by_sym: Dict[str, List[float]] = defaultdict(list)
    last_recv_by_sym: Dict[str, float] = {}
    msg_count_by_sym: Dict[str, int] = defaultdict(int)
    ts_key_seen: Optional[str] = None
    sample_keys_without_ts: Optional[List[str]] = None

    start_mono = time.perf_counter()
    deadline = start_mono + duration_secs
    next_ping_mono = start_mono + 1.0
    ping_toggle = 0

    try:
        while time.perf_counter() < deadline:
            now_mono = time.perf_counter()
            if now_mono >= next_ping_mono:
                if ping_toggle % 2 == 0 and pending_app_ping_t is None:
                    pending_app_ping_t = now_mono
                    ws.send_text(json.dumps({"type": "ping"}))
                elif pending_ws_ping_t is None:
                    pending_ws_ping_t = now_mono
                    ws.send_ping(b"fhft")
                ping_toggle += 1
                next_ping_mono = now_mono + 2.0

            try:
                opcode, payload = ws.recv_frame()
            except socket.timeout:
                continue
            except EOFError:
                break

            recv_epoch_ms = now_ms()
            recv_mono = time.perf_counter()

            if opcode == 0x9:  # server WS ping
                ws.send_pong(payload)
                continue
            if opcode == 0xA:  # WS pong
                if pending_ws_ping_t is not None:
                    ws_ping_rtts.append((recv_mono - pending_ws_ping_t) * 1000.0)
                    pending_ws_ping_t = None
                continue
            if opcode == 0x8:  # close
                break
            if opcode != 0x1:
                continue

            try:
                msg = json.loads(payload.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                continue

            mtype = str(msg.get("type", ""))
            if mtype == "ping":
                ws.send_text(json.dumps({"type": "pong"}))
                continue
            if mtype == "pong":
                if pending_app_ping_t is not None:
                    app_ping_rtts.append((recv_mono - pending_app_ping_t) * 1000.0)
                    pending_app_ping_t = None
                continue

            channel = str(msg.get("channel", ""))
            if not channel.startswith("order_book:"):
                if not channel.startswith("order_book/"):
                    continue
            # Lighter 频道回包常见为 "order_book:19" 或 "order_book/19"
            sep = ":" if ":" in channel else "/"
            try:
                mid = int(channel.split(sep, 1)[1])
            except (IndexError, ValueError):
                continue
            sym = id_to_sym.get(mid, f"MKT-{mid}")
            msg_count_by_sym[sym] += 1

            # 跳过首帧 subscribed 快照，只统计流式增量单向延迟与帧间隔
            if mtype.startswith("subscribed"):
                continue

            if sym in last_recv_by_sym:
                inter_arrival_by_sym[sym].append((recv_mono - last_recv_by_sym[sym]) * 1000.0)
            last_recv_by_sym[sym] = recv_mono

            ex_ts_ms, hit_key = extract_exchange_ts_ms(msg)
            if ex_ts_ms is not None:
                ts_key_seen = ts_key_seen or hit_key
                lag_ms = recv_epoch_ms - ex_ts_ms
                one_way_all.append(lag_ms)
                one_way_by_sym[sym].append(lag_ms)
            elif sample_keys_without_ts is None:
                sample_keys_without_ts = sorted(msg.keys())
    finally:
        ws.close()

    elapsed_secs = max(0.001, time.perf_counter() - start_mono)
    ow_summary = summarize(one_way_all)
    app_ping_summary = summarize(app_ping_rtts)
    ws_ping_summary = summarize(ws_ping_rtts)

    # 若盘口帧未携带交易所时间戳，则退回用 Ping RTT / 2 作为网络单向延迟下界参考
    p50_ref = ow_summary["p50"]
    ref_source = "one_way(recv-ex)"
    if p50_ref is None:
        ping_p50 = app_ping_summary["p50"] or ws_ping_summary["p50"]
        if ping_p50 is not None:
            p50_ref = round(ping_p50 / 2.0, 2)
            ref_source = "ping_rtt/2 (fallback: no ex_ts in order_book)"

    if p50_ref is None:
        verdict = "INSUFFICIENT_DATA"
    elif p50_ref < 40.0:
        verdict = f"GO ({ref_source} P50={p50_ref} ms < 40 ms: 适合接入 arcus-rwa-mm 做 BULK || Lighter 双快锚)"
    elif p50_ref <= 80.0:
        verdict = f"BORDERLINE ({ref_source} P50={p50_ref} ms in [40, 80] ms: 需结合 RTH 实盘双录确认净先手)"
    else:
        verdict = f"NO-GO ({ref_source} P50={p50_ref} ms > 80 ms: 落后于东京 Arcus 9.5 ms，不适合做毫秒撤单锚)"

    return {
        "elapsed_secs": round(elapsed_secs, 2),
        "rest_order_book_details_rtt_ms": round(rest_rtt_ms, 2),
        "ws_tcp_tls_ms": round(tcp_tls_ms, 2),
        "ws_upgrade_ms": round(ws_upgrade_ms, 2),
        "resolved_markets": markets,
        "app_ping_rtt_ms": app_ping_summary,
        "ws_ping_rtt_ms": ws_ping_summary,
        "one_way_lag_ms_all": ow_summary,
        "ts_field_detected": ts_key_seen,
        "sample_keys_without_ts": sample_keys_without_ts,
        "by_symbol": {
            sym: {
                "market_id": markets.get(sym),
                "msgs": msg_count_by_sym[sym],
                "msgs_per_sec": round(msg_count_by_sym[sym] / elapsed_secs, 2),
                "one_way_lag_ms": summarize(one_way_by_sym[sym]),
                "inter_arrival_ms": summarize(inter_arrival_by_sym[sym]),
            }
            for sym in sorted(markets.keys())
        },
        "verdict": verdict,
    }


def render_report(r: Dict[str, Any]) -> str:
    lines = [
        "=" * 72,
        "Lighter 主网东京节点只读延迟测速报告 (probe_lighter_tokyo.py)",
        "=" * 72,
        f"采样时长: {r['elapsed_secs']}s | 已解析活跃市场: {r['resolved_markets']}",
        f"建连基准: REST /orderBookDetails={r['rest_order_book_details_rtt_ms']} ms "
        f"| TCP+TLS={r['ws_tcp_tls_ms']} ms | WS Upgrade={r['ws_upgrade_ms']} ms",
    ]
    for label, key in (("App Ping/Pong RTT", "app_ping_rtt_ms"), ("WS  Ping/Pong RTT", "ws_ping_rtt_ms")):
        s = r[key]
        if s["n"] > 0:
            lines.append(
                f"{label}: n={s['n']:<3} P50={s['p50']} ms | P95={s['p95']} ms | P99={s['p99']} ms (min={s['min']}, max={s['max']})"
            )
    ow = r["one_way_lag_ms_all"]
    if ow["n"] > 0:
        lines.append(
            f"盘口单向延迟 (recv - ex, field={r['ts_field_detected']}): "
            f"n={ow['n']} P50={ow['p50']} ms | P95={ow['p95']} ms | P99={ow['p99']} ms (min={ow['min']}, max={ow['max']})"
        )
    else:
        lines.append(
            f"盘口单向延迟 (recv - ex): 未检测到交易所时间戳字段 (sample_keys={r['sample_keys_without_ts']})"
        )
    lines.append("\n分标的盘口明细:")
    for sym, info in r["by_symbol"].items():
        s = info["one_way_lag_ms"]
        ia = info["inter_arrival_ms"]
        ow_str = f"P50={s['p50']}ms P95={s['p95']}ms P99={s['p99']}ms (n={s['n']})" if s["n"] > 0 else "no_ts"
        ia_str = f"P50={ia['p50']}ms P95={ia['p95']}ms" if ia["n"] > 0 else "N/A"
        lines.append(
            f"  - {sym:<8} (id={info['market_id']:<3}) msgs={info['msgs']:<5} ({info['msgs_per_sec']:.1f}/s) "
            f"| one_way: {ow_str} | delta_gap: {ia_str}"
        )
    lines.append("\n对照东京同城基线: Arcus WS 单向 P50 = 9.54 ms | BULK l2Delta P50 = 6.91 ms (P95 71 ms)")
    lines.append(f"综合结论: {r['verdict']}")
    lines.append("=" * 72)
    return "\n".join(lines)


def run_self_test() -> None:
    sample_details = {
        "order_book_details": [
            {"symbol": "CRCL", "market_id": 101, "status": "active"},
            {"symbol": "MSTR", "market_id": 102, "status": "active"},
            {"symbol": "OLD", "market_id": 999, "status": "inactive"},
        ]
    }
    res = resolve_lighter_markets(sample_details, ["CRCL-USD", "MSTR", "OLD"])
    assert res == {"CRCL": 101, "MSTR": 102}, f"unexpected resolve: {res}"

    assert normalize_epoch_ms(1796980280) == 1796980280000.0
    assert normalize_epoch_ms(1796980280123) == 1796980280123.0
    assert normalize_epoch_ms(1796980280123456) == 1796980280123.456
    assert normalize_epoch_ms(1796980280123456789) == 1796980280123.4568

    ts, key = extract_exchange_ts_ms({"type": "update/order_book", "timestamp": 1796980280500})
    assert ts == 1796980280500.0 and key == "timestamp"

    frame = build_ws_client_frame(0x1, b'{"type":"ping"}')
    assert frame[0] == 0x81 and (frame[1] & 0x80) == 0x80
    assert summarize([10.0, 20.0, 30.0, 40.0, 50.0])["p50"] == 30.0

    print("probe_lighter_tokyo.py --self-test PASSED")


def main() -> int:
    parser = argparse.ArgumentParser(description="Read-only Tokyo -> Lighter WS latency probe")
    parser.add_argument("--rest-url", default=DEFAULT_REST_URL, help="Lighter orderBookDetails REST URL")
    parser.add_argument("--ws-url", default=DEFAULT_WS_URL, help="Lighter WS stream URL")
    parser.add_argument("--symbols", default=DEFAULT_SYMBOLS, help="Comma-separated symbols to subscribe")
    parser.add_argument("--duration", type=float, default=60.0, help="Probe duration in seconds")
    parser.add_argument("--json", action="store_true", help="Output JSON")
    parser.add_argument("--self-test", action="store_true", help="Run built-in unit self-test")
    args = parser.parse_args()

    if args.self_test:
        run_self_test()
        return 0

    syms = [s.strip() for s in args.symbols.split(",") if s.strip()]
    report = run_probe(args.rest_url, args.ws_url, syms, args.duration)
    if args.json:
        print(json.dumps(report, indent=2, ensure_ascii=False))
    else:
        print(render_report(report))
    return 0


if __name__ == "__main__":
    sys.exit(main())
