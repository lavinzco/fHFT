"""Public trade tape companion for /root/dextool/record_arb_ticks.py."""
import asyncio
import calendar
import json
import logging
import math
import os
import random
import re
import shutil
import signal
import sqlite3
import time
import uuid
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent / "data" / "trades"
NS = 10**9
FLUSH = 30
ISO = re.compile(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?(?:Z|\+00:00)")
FIELDS = dict(local_ts_ns="int64", exch_ts_ns="int64", exch="string", symbol="string",
              raw_symbol="string", trade_id="string", side="string", price="float64",
              size="float64", price_text="string", size_text="string", execution_type="string",
              source="string", market_id="int64", sequence="int64", nonce="int64",
              session="string", frame_index="int64", transaction_time_raw="string")


def iso_ns(text):
    m = ISO.fullmatch(text)
    if not m:
        raise ValueError("not a UTC timestamp")
    whole, frac = m.groups()
    return calendar.timegm(datetime.fromisoformat(whole).timetuple()) * NS + int((frac or "").ljust(9, "0"))


def normalize(exch, symbol, raw, frame, tr, local, session, index, source):
    if exch == "qfex":
        ts = iso_ns(tr["time"])
        side = tr["side"].upper()
        kind = tr.get("execution_type", "UNKNOWN")
        market = None
    else:
        ts = int(tr["timestamp"]) * 10**6
        market = int(tr["market_id"])
        if type(tr["is_maker_ask"]) is not bool:
            raise ValueError("invalid maker side")
        side = "BUY" if tr["is_maker_ask"] else "SELL"
        kind = tr.get("type", "trade").upper()
    key = tr.get("trade_id_str") or tr.get("trade_id")
    px, sz = float(tr["price"]), float(tr["size"])
    if key is None or not str(key).strip() or side not in ("BUY", "SELL"):
        raise ValueError("invalid trade id or side")
    if not (0 < px < math.inf and 0 < sz < math.inf and 10**18 < ts < 2**63):
        raise ValueError("bad price, size, or timestamp")
    return dict(local_ts_ns=local, exch_ts_ns=ts, exch=exch, symbol=symbol, raw_symbol=raw,
                trade_id=str(key), side=side, price=px, size=sz, price_text=str(tr["price"]),
                size_text=str(tr["size"]), execution_type=kind, source=source,
                market_id=market, sequence=int(frame["sequence"]) if "sequence" in frame else None,
                nonce=int(frame["nonce"]) if "nonce" in frame else None,
                session=session, frame_index=index,
                transaction_time_raw=str(tr["transaction_time"]) if "transaction_time" in tr else None)


def records(exch, frame, mapping, local, session, since, counts):
    if exch == "qfex":
        if frame.get("type") != "trade":
            return
        trades = [frame]
        source = "live"
    else:
        if frame.get("type") not in ("subscribed/trade", "update/trade"):
            return
        trades = (frame.get("trades") or []) + (frame.get("liquidation_trades") or [])
        source = "snapshot" if frame["type"] == "subscribed/trade" else "live"
    for i, tr in enumerate(trades):
        try:
            key = tr["symbol"] if exch == "qfex" else int(tr["market_id"])
            symbol, raw = mapping[key]
            row = normalize(exch, symbol, raw, frame, tr, local, session, i, source)
            if source == "snapshot" and row["exch_ts_ns"] < since:
                counts["old_snapshot"] += 1
                continue
            yield row
        except (ValueError, TypeError, KeyError, OverflowError, AttributeError) as exc:
            counts["rejected"] += 1
            if counts["rejected"] <= 3:
                logging.warning("%s invalid trade: %s", exch, exc)


class Store:
    def __init__(self, base):
        self.base = base
        self.state = base / "_state"
        self.state.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(self.state / "tape.db", check_same_thread=False)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS tape (
            id INTEGER PRIMARY KEY AUTOINCREMENT, venue TEXT, symbol TEXT, tid TEXT,
            received INTEGER, body TEXT, UNIQUE(venue,symbol,tid));
        CREATE INDEX IF NOT EXISTS pending ON tape(id) WHERE body IS NOT NULL;
        CREATE INDEX IF NOT EXISTS recent ON tape(received);
        CREATE TABLE IF NOT EXISTS meta (k TEXT PRIMARY KEY, v INTEGER);
        """)
        self.db.execute("INSERT OR IGNORE INTO meta VALUES ('start',?)", (time.time_ns(),))
        self.db.commit()
        self.start = self.db.execute("SELECT v FROM meta WHERE k='start'").fetchone()[0]

    def add(self, rows):
        before = self.db.total_changes
        with self.db:
            self.db.executemany("INSERT OR IGNORE INTO tape(venue,symbol,tid,received,body) VALUES(?,?,?,?,?)",
                                [(r["exch"], r["symbol"], r["trade_id"], r["local_ts_ns"],
                                  json.dumps(r, separators=(",", ":"))) for r in rows])
        return self.db.total_changes - before

    def flush(self):
        import pyarrow as pa
        import pyarrow.parquet as pq
        written = 0
        while True:
            batch = self.db.execute("SELECT id,received,body FROM tape WHERE body IS NOT NULL ORDER BY id LIMIT 10000").fetchall()
            if not batch:
                break
            first, ts, _ = batch[0]
            hour = ts // (3600 * NS)
            rows = []
            for key, stamp, body in batch:
                if stamp // (3600 * NS) != hour:
                    break
                rows.append(json.loads(body))
                last = key
            folder = self.base / datetime.fromtimestamp(ts // NS, timezone.utc).strftime("dt=%Y-%m-%d/hr=%H")
            folder.mkdir(parents=True, exist_ok=True)
            dest = folder / f"trades_{ts}_{first}.parquet"
            tmp = dest.with_suffix(".tmp")
            table = pa.Table.from_pylist(rows, schema=pa.schema(list(FIELDS.items())))
            pq.write_table(table, tmp, compression="zstd")
            with tmp.open("rb") as f:
                os.fsync(f.fileno())
            os.replace(tmp, dest)
            fd = os.open(folder, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
            with self.db:
                self.db.execute("UPDATE tape SET body=NULL WHERE id BETWEEN ? AND ?", (first,last))
            written += len(rows)
        with self.db:
            self.db.execute("DELETE FROM tape WHERE body IS NULL AND received<?", (time.time_ns()-86400*NS,))
        return written


async def receive(exch, url, mapping, queue, status, start):
    import websockets
    backoff = 2
    st = status[exch]
    while True:
        connected = time.monotonic()
        sender = None
        sid = uuid.uuid4().hex
        st.update(connected=False, confirmed=0, session=sid, expected=len(mapping))
        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=15, close_timeout=4,
                                          max_size=8*1024**2, open_timeout=15) as ws:
                st["connected"] = True
                ack = set()
                if exch == "qfex":
                    await ws.send(json.dumps(dict(type="subscribe", channels=["trade"], symbols=list(mapping))))
                else:
                    async def subscribe():
                        for market in mapping:
                            await ws.send(json.dumps(dict(type="subscribe", channel=f"trade/{market}")))
                            await asyncio.sleep(.1)
                    sender = asyncio.create_task(subscribe())
                while True:
                    raw = await asyncio.wait_for(ws.recv(), 45 if len(ack)<len(mapping) else 60*60)
                    local = time.time_ns()
                    if sender is not None and sender.done():
                        sender.result()
                    msg = json.loads(raw)
                    typ = msg.get("type")
                    if typ == "ping":
                        await ws.send('{"type":"pong"}')
                        continue
                    if typ == "error" or "error" in msg:
                        raise RuntimeError(str(msg)[:220])
                    if typ == "subscribed" and "trade" in msg.get("channels", []):
                        ack.update(set(msg.get("symbols", [])) & mapping.keys())
                    if typ == "subscribed/trade":
                        key = int(msg["channel"].split(":")[-1])
                        if key in mapping:
                            ack.add(key)
                    if len(ack) != st["confirmed"]:
                        st["confirmed"] = len(ack)
                        if len(ack)==len(mapping):
                            logging.info("%s confirmed %s", exch, len(ack))
                    if len(ack)<len(mapping) and time.monotonic()-connected>45:
                        raise RuntimeError("incomplete subscription")
                    since = max(start, local-86400*NS)
                    for row in records(exch, msg, mapping, local, sid, since, st):
                        st[row["source"]] += 1
                        st["last_recv_ns"] = local
                        await queue.put(row)
        except Exception as exc:
            logging.warning("%s reconnect: %s", exch, exc)
        finally:
            if sender is not None:
                sender.cancel()
                await asyncio.gather(sender, return_exceptions=True)
        st["connected"] = False
        st["reconnects"] += 1
        if time.monotonic()-connected>120:
            backoff = 2
        await asyncio.sleep(backoff + random.random())
        backoff = min(90, backoff*2)

async def writer(store, queue, status, done):
    deadline = time.monotonic()+10
    while not done.is_set() or not queue.empty():
        batch = []
        try:
            batch.append(await asyncio.wait_for(queue.get(), .25))
        except asyncio.TimeoutError:
            pass
        while not queue.empty() and len(batch)<2000:
            batch.append(queue.get_nowait())
        if batch:
            added = await asyncio.to_thread(store.add, batch)
            status["duplicates"] += len(batch)-added
        if time.monotonic()>=deadline:
            if shutil.disk_usage(store.base).free < 5*1024**3:
                raise RuntimeError("disk reserve reached")
            status["written"] += await asyncio.to_thread(store.flush)
            status.update(updated_ns=time.time_ns(), queue=queue.qsize())
            tmp = store.state/"health.tmp"
            tmp.write_text(json.dumps(status, sort_keys=True))
            tmp.replace(store.state/"health.json")
            logging.info("written=%s duplicates=%s backlog=%s", status["written"],status["duplicates"],queue.qsize())
            deadline = time.monotonic()+FLUSH
    await asyncio.to_thread(store.flush)


async def main():
    import fcntl
    import httpx
    from recorder.adapters import lighter, qfex
    ROOT.mkdir(parents=True, exist_ok=True)
    lock = (ROOT/"_lock").open("a")
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    if shutil.disk_usage(ROOT).free < 5*1024**3:
        raise RuntimeError("insufficient disk reserve")
    store = Store(ROOT)
    recovered = await asyncio.to_thread(store.flush)
    logging.info("recovered=%s", recovered)
    async with httpx.AsyncClient(timeout=20) as client:
        l,q = await asyncio.gather(lighter.LighterAdapter().discover(client),qfex.discover_symbols())
    common = sorted(l.keys() & q.keys())
    if not common:
        raise RuntimeError("no common symbols")
    lm = {int(l[s].market_id):(s,l[s].raw_symbol) for s in common}
    qm = {q[s]:(s,q[s]) for s in common}
    status = dict(lighter=Counter(),qfex=Counter(),symbols=common,started_ns=time.time_ns(),
                  written=0,duplicates=0,recovered=recovered)
    queue = asyncio.Queue(50000)
    stop,done = asyncio.Event(),asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM,signal.SIGINT):
        loop.add_signal_handler(sig,stop.set)
    out = asyncio.create_task(writer(store,queue,status,done))
    feeds = [asyncio.create_task(receive(e,url,mp,queue,status,store.start)) for e,url,mp in
             [('lighter',lighter.LIGHTER_WS_URL,lm),('qfex',qfex.WS_URL,qm)]]
    wait = asyncio.create_task(stop.wait())
    try:
        finished,_ = await asyncio.wait([out,wait,*feeds],return_when=asyncio.FIRST_COMPLETED)
        for task in finished:
            task.result()
    finally:
        for task in [wait,*feeds]:
            task.cancel()
        await asyncio.gather(wait,*feeds,return_exceptions=True)
        done.set()
        await out
        store.db.close()
        lock.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO,format="%(asctime)s %(levelname)s %(message)s")
    asyncio.run(main())
