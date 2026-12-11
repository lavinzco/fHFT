"""paper-sim desktop GUI (tkinter, stdlib only).

Pick venue (BULK / Arcus) and symbol, then run paper_bulk / paper_arcus
and watch live queue-position progress, BBO, fills, PnL curve and stats.
"""
import json
import os
import queue
import re
import subprocess
import threading
import tkinter as tk
import tomllib
from tkinter import filedialog, messagebox, ttk

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REPO = os.path.dirname(ROOT)
BULK_CFG = os.path.join(REPO, "bulk-us500-mm", "config.example.toml")
ARCUS_CFGS = [
    os.path.join(REPO, "arcus-rwa-mm", "config", "sandbox_300u.toml"),
    os.path.join(REPO, "arcus-rwa-mm", "config", "weekend_100u.toml"),
]

# Default synthetic parameters: (start_mid, tick, step)
BULK_SYMBOLS = {
    "US500-USD": (7200.0, 0.001, 0.0001),
    "BTC-USD": (95000.0, 0.1, 0.0001),
    "ETH-USD": (3300.0, 0.01, 0.001),
    "SOL-USD": (180.0, 0.001, 0.01),
    "NVDA-USD": (140.0, 0.001, 0.001),
    "TSLA-USD": (350.0, 0.01, 0.001),
    "MSTR-USD": (300.0, 0.01, 0.001),
}
ARCUS_PRESETS = {
    "MSTR-USD": (300.0, 0.01, 0.0001),
    "CRCL-USD": (90.0, 0.01, 0.0001),
    "NVDA-USD": (140.0, 0.01, 0.0001),
    "TSLA-USD": (350.0, 0.01, 0.0001),
    "COIN-USD": (260.0, 0.01, 0.0001),
}

FILL_RE = re.compile(
    r"\[fill\] (\w+) #?(\d+) @ ([\d.]+) sz=([\d.]+) wait=(\d+)ms ahead0=([\d.]+) \| net=([-\d.]+) pnl=([-\d.]+)"
)
STATE_LABELS = {"pending": "待生效", "resting": "排队中", "cancelling": "撤单在途"}


def find_exe(name):
    best = None
    for prof in ("release", "debug"):
        p = os.path.join(ROOT, "target", prof, name + ".exe")
        if os.path.exists(p) and (best is None or os.path.getmtime(p) > os.path.getmtime(best)):
            best = p
    return best


def arcus_symbols(cfg_path):
    try:
        with open(cfg_path, "rb") as f:
            return [m["symbol"] for m in tomllib.load(f).get("markets", [])]
    except Exception:
        return []


def queue_bar(ahead, ahead0):
    if ahead0 <= 1e-12:
        return "[██████████] 100%"
    pct = max(0.0, min(1.0, 1.0 - ahead / ahead0))
    filled = int(round(pct * 10))
    return "[%s%s] %3d%%" % ("█" * filled, "░" * (10 - filled), int(round(pct * 100)))


class App(tk.Tk):
    def __init__(self):
        super().__init__()
        self.title("fHFT Paper Sim - 挂单排队模拟盘")
        self.geometry("1240x820")
        self.proc = None
        self.q = queue.Queue()
        self.pnl = []
        self._build()
        self.on_venue()
        self.after(80, self.pump)
        self.protocol("WM_DELETE_WINDOW", self.on_close)

    # ------------------------------------------------------------ layout
    def _build(self):
        left = ttk.LabelFrame(self, text="模拟参数", padding=8)
        left.pack(side="left", fill="y", padx=6, pady=6)

        self.v = {
            k: tk.StringVar(value=val)
            for k, val in dict(
                venue="BULK",
                env="mainnet",
                symbol="US500-USD",
                mode="synthetic",
                duration="600",
                speed="20",
                cancel_model="proportional",
                submit_lat="15",
                cancel_lat="15",
                fee="-0.5",
                seed="42",
                start_mid="7200",
                tick="0.001",
                step="0.0001",
                config=BULK_CFG,
            ).items()
        }

        def row(label, widget):
            r = ttk.Frame(left)
            r.pack(fill="x", pady=2)
            ttk.Label(r, text=label, width=14).pack(side="left")
            widget.pack(side="left", fill="x", expand=True)
            return widget

        venue = row(
            "交易所 / 策略",
            ttk.Combobox(left, textvariable=self.v["venue"], values=["BULK", "Arcus"], state="readonly"),
        )
        venue.bind("<<ComboboxSelected>>", lambda e: self.on_venue())

        self.env_cb = row(
            "Arcus 网络",
            ttk.Combobox(left, textvariable=self.v["env"], values=["mainnet", "testnet"], state="readonly"),
        )
        self.cfg_cb = row("配置文件", ttk.Combobox(left, textvariable=self.v["config"], values=[BULK_CFG]))
        self.cfg_cb.bind("<<ComboboxSelected>>", lambda e: self.on_config())
        ttk.Button(left, text="浏览配置…", command=self.browse).pack(anchor="e", pady=(0, 4))

        self.sym_cb = row("模拟标的", ttk.Combobox(left, textvariable=self.v["symbol"]))
        self.sym_cb.bind("<<ComboboxSelected>>", lambda e: self.on_symbol())
        ttk.Label(left, text="可下拉选择或直接输入任意标的", foreground="#777", font=("Segoe UI", 8)).pack(
            anchor="e", pady=(0, 4)
        )

        row("行情模式", ttk.Combobox(left, textvariable=self.v["mode"], values=["synthetic", "live"], state="readonly"))
        row("时长(秒)", ttk.Entry(left, textvariable=self.v["duration"]))
        row("回放倍速(0=最快)", ttk.Entry(left, textvariable=self.v["speed"]))
        row(
            "撤单排队模型",
            ttk.Combobox(
                left,
                textvariable=self.v["cancel_model"],
                values=["conservative", "proportional", "optimistic"],
                state="readonly",
            ),
        )
        row("下单延迟(ms)", ttk.Entry(left, textvariable=self.v["submit_lat"]))
        row("撤单延迟(ms)", ttk.Entry(left, textvariable=self.v["cancel_lat"]))
        row("Maker费(bps)", ttk.Entry(left, textvariable=self.v["fee"]))

        ttk.Separator(left).pack(fill="x", pady=6)
        ttk.Label(left, text="synthetic 合成行情参数", font=("Segoe UI", 9, "bold")).pack(anchor="w")
        row("起始中间价", ttk.Entry(left, textvariable=self.v["start_mid"]))
        row("最小跳动 tick", ttk.Entry(left, textvariable=self.v["tick"]))
        row("数量步长 step", ttk.Entry(left, textvariable=self.v["step"]))
        row("随机种子", ttk.Entry(left, textvariable=self.v["seed"]))

        bf = ttk.Frame(left)
        bf.pack(fill="x", pady=10)
        self.btn_start = ttk.Button(bf, text="▶ 开始模拟", command=self.start)
        self.btn_start.pack(side="left", expand=True, fill="x", padx=(0, 4))
        self.btn_stop = ttk.Button(bf, text="■ 停止", command=self.stop, state="disabled")
        self.btn_stop.pack(side="left", expand=True, fill="x")

        self.status = tk.StringVar(value="就绪")
        ttk.Label(left, textvariable=self.status, wraplength=240, foreground="#444").pack(anchor="w")

        # ---------------- right pane
        right = ttk.Frame(self)
        right.pack(side="left", fill="both", expand=True, padx=6, pady=6)

        # 1. stats grid
        sf = ttk.LabelFrame(right, text="汇总统计", padding=6)
        sf.pack(fill="x")
        self.sv = {}
        keys = [
            ("submitted", "已提交"),
            ("accepted", "已上盘"),
            ("rejected", "ALO拒单"),
            ("canceled", "已撤单"),
            ("fills", "成交笔数"),
            ("fill_rate", "订单成交率"),
            ("queue_wait", "平均排队(ms)"),
            ("init_ahead", "平均初始队前"),
            ("net", "净仓位"),
            ("realized", "已实现PnL"),
            ("total", "总PnL(USD)"),
            ("volume", "成交额"),
            ("mo1", "1s markout"),
            ("mo5", "5s markout"),
            ("mo30", "30s markout"),
            ("cif", "撤单在途成交"),
        ]
        for i, (k, label) in enumerate(keys):
            self.sv[k] = tk.StringVar(value="-")
            c = ttk.Frame(sf)
            c.grid(row=i // 4, column=i % 4, sticky="w", padx=10, pady=2)
            ttk.Label(c, text=label, foreground="#666").pack(anchor="w")
            ttk.Label(c, textvariable=self.sv[k], font=("Segoe UI", 10, "bold")).pack(anchor="w")

        # 2. live BBO & queue table
        qf = ttk.LabelFrame(right, text="实时盘口与当前挂单排队状态", padding=6)
        qf.pack(fill="x", pady=6)
        self.bbo_var = tk.StringVar(value="BBO: -")
        ttk.Label(qf, textvariable=self.bbo_var, font=("Consolas", 10, "bold"), foreground="#1a4f8b").pack(
            anchor="w", pady=(0, 4)
        )
        qcols = ("side", "id", "state", "px", "rem", "ahead", "ahead0", "progress")
        qnames = ("方向", "订单ID", "状态", "挂单价", "剩余/总量", "当前队前", "初始队前", "排队进度")
        qwidths = (55, 65, 75, 95, 115, 90, 90, 145)
        self.qtree = ttk.Treeview(qf, columns=qcols, show="headings", height=4)
        for c, n, w in zip(qcols, qnames, qwidths):
            self.qtree.heading(c, text=n)
            self.qtree.column(c, width=w, anchor="e" if c not in ("side", "state", "progress") else "center")
        self.qtree.pack(fill="x")

        # 3. PnL chart
        cf = ttk.LabelFrame(right, text="PnL 曲线（按成交）", padding=4)
        cf.pack(fill="x", pady=(0, 6))
        self.canvas = tk.Canvas(cf, height=130, bg="white", highlightthickness=0)
        self.canvas.pack(fill="x")
        self.canvas.bind("<Configure>", lambda e: self.draw())

        # 4. fills & log tabs
        nb = ttk.Notebook(right)
        nb.pack(fill="both", expand=True)

        ff = ttk.Frame(nb)
        nb.add(ff, text="成交明细")
        cols = ("side", "id", "px", "sz", "wait", "ahead0", "net", "pnl")
        names = ("方向", "订单", "价格", "数量", "排队(ms)", "初始队前", "净仓", "PnL")
        self.tree = ttk.Treeview(ff, columns=cols, show="headings", height=9)
        for c, n in zip(cols, names):
            self.tree.heading(c, text=n)
            self.tree.column(c, width=90, anchor="e")
        self.tree.pack(side="left", fill="both", expand=True)
        sb = ttk.Scrollbar(ff, command=self.tree.yview)
        sb.pack(side="right", fill="y")
        self.tree.configure(yscrollcommand=sb.set)

        lf = ttk.Frame(nb)
        nb.add(lf, text="运行日志")
        self.log = tk.Text(lf, height=9, wrap="none", font=("Consolas", 9))
        self.log.pack(fill="both", expand=True)

    # ------------------------------------------------------------ venue/symbol handling
    def on_venue(self):
        if self.v["venue"].get() == "BULK":
            self.env_cb.configure(state="disabled")
            self.cfg_cb["values"] = [BULK_CFG]
            self.v["config"].set(BULK_CFG)
            self.sym_cb["values"] = list(BULK_SYMBOLS)
            self.sym_cb.configure(state="normal")
            self.v["symbol"].set("US500-USD")
            self.v["fee"].set("-0.5")
            self.v["submit_lat"].set("15")
            self.v["cancel_lat"].set("15")
        else:
            self.env_cb.configure(state="readonly")
            self.cfg_cb["values"] = ARCUS_CFGS
            self.v["config"].set(ARCUS_CFGS[0])
            self.sym_cb.configure(state="normal")
            self.v["fee"].set("0.0")
            self.v["submit_lat"].set("20")
            self.v["cancel_lat"].set("20")
            self.on_config()
        self.on_symbol()

    def on_config(self):
        if self.v["venue"].get() == "Arcus":
            cfg_syms = arcus_symbols(self.v["config"].get())
            merged = list(cfg_syms)
            for s in ARCUS_PRESETS:
                if s not in merged:
                    merged.append(s)
            self.sym_cb["values"] = merged
            if cfg_syms and self.v["symbol"].get() not in merged:
                self.v["symbol"].set(cfg_syms[0])
            elif cfg_syms and self.v["symbol"].get() not in cfg_syms:
                self.v["symbol"].set(cfg_syms[0])
            self.on_symbol()

    def on_symbol(self):
        s = self.v["symbol"].get().strip()
        table = BULK_SYMBOLS if self.v["venue"].get() == "BULK" else ARCUS_PRESETS
        if s in table:
            mid, tick, step = table[s]
        elif self.v["venue"].get() == "BULK":
            mid, tick, step = 100.0, 0.001, 0.0001
        else:
            mid, tick, step = 100.0, 0.01, 0.0001
        self.v["start_mid"].set(str(mid))
        self.v["tick"].set(str(tick))
        self.v["step"].set(str(step))

    def browse(self):
        p = filedialog.askopenfilename(filetypes=[("TOML", "*.toml")])
        if p:
            self.v["config"].set(p)
            self.on_config()

    # ------------------------------------------------------------ run control
    def start(self):
        if self.proc:
            return
        bulk = self.v["venue"].get() == "BULK"
        exe = find_exe("paper_bulk" if bulk else "paper_arcus")
        if not exe:
            messagebox.showerror("未找到程序", "请先在 paper-sim 目录执行 cargo build --release")
            return
        g = lambda k: self.v[k].get().strip()
        sym = g("symbol")
        if not sym:
            messagebox.showwarning("缺少标的", "请选择或输入模拟标的")
            return
        safe_sym = re.sub(r"[^A-Za-z0-9._-]", "_", sym)
        args = [
            exe,
            "--config", g("config"),
            "--mode", g("mode"),
            "--symbol", sym,
            "--duration-secs", g("duration"),
            "--cancel-model", g("cancel_model"),
            "--submit-latency-ms", g("submit_lat"),
            "--cancel-latency-ms", g("cancel_lat"),
            "--maker-fee-bps=" + g("fee"),
            "--seed", g("seed"),
            "--start-mid", g("start_mid"),
            "--tick", g("tick"),
            "--step", g("step"),
            "--status-secs", "2",
            "--speed", g("speed"),
            "--log", os.path.join(ROOT, "logs", "paper_%s_%s.jsonl" % ("bulk" if bulk else "arcus", safe_sym)),
        ]
        if not bulk:
            args += ["--env", g("env")]

        for k in self.sv.values():
            k.set("-")
        self.bbo_var.set("BBO: 等待行情...")
        self.qtree.delete(*self.qtree.get_children())
        self.tree.delete(*self.tree.get_children())
        self.log.delete("1.0", "end")
        self.pnl = []
        self.draw()

        try:
            self.proc = subprocess.Popen(
                args,
                cwd=ROOT,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                encoding="utf-8",
                errors="replace",
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
        except OSError as e:
            messagebox.showerror("启动失败", str(e))
            return
        self.btn_start["state"] = "disabled"
        self.btn_stop["state"] = "normal"
        self.status.set("运行中: %s %s (%s)" % (g("venue"), sym, g("mode")))
        threading.Thread(target=self.reader, args=(self.proc,), daemon=True).start()

    def stop(self):
        if self.proc:
            self.proc.terminate()

    def reader(self, p):
        for line in p.stdout:
            self.q.put(line.rstrip("\n"))
        p.wait()
        self.q.put(None)

    def on_close(self):
        self.stop()
        self.destroy()

    # ------------------------------------------------------------ output handling
    def pump(self):
        n = 0
        latest_queue = None
        while n < 500:
            try:
                line = self.q.get_nowait()
            except queue.Empty:
                break
            n += 1
            if line is None:
                code = self.proc.returncode if self.proc else 0
                self.proc = None
                self.btn_start["state"] = "normal"
                self.btn_stop["state"] = "disabled"
                self.status.set("已结束 (exit=%s)" % code)
                continue
            if line.startswith("[queue] "):
                latest_queue = line[8:]
            else:
                self.handle(line)
        if latest_queue is not None:
            self.update_queue(latest_queue)
        self.after(80, self.pump)

    def update_queue(self, payload):
        try:
            data = json.loads(payload)
        except Exception:
            return
        bbo = data.get("bbo")
        if bbo and len(bbo) == 4:
            bp, bs, ap, as_ = bbo
            mid = (bp + ap) / 2.0
            sp = (ap - bp) / mid * 1e4 if mid > 0 else 0.0
            self.bbo_var.set("买一: %.4f (%.3f)   |   卖一: %.4f (%.3f)   |   点差: %.2f bps" % (bp, bs, ap, as_, sp))
        self.qtree.delete(*self.qtree.get_children())
        for o in data.get("orders", []):
            side = o.get("side", "")
            ahead = float(o.get("ahead", 0.0))
            ahead0 = float(o.get("ahead0", 0.0))
            st = STATE_LABELS.get(o.get("state", ""), o.get("state", ""))
            tag = "buy" if side == "buy" else "sell"
            self.qtree.insert(
                "",
                "end",
                values=(
                    "买" if side == "buy" else "卖",
                    "#%s" % o.get("id", ""),
                    st,
                    "%.4f" % float(o.get("px", 0.0)),
                    "%.4f / %.4f" % (float(o.get("rem", 0.0)), float(o.get("sz", 0.0))),
                    "%.3f" % ahead,
                    "%.3f" % ahead0,
                    queue_bar(ahead, ahead0) if o.get("state") != "pending" else "等待上盘...",
                ),
                tags=(tag,),
            )

    def handle(self, line):
        m = FILL_RE.search(line)
        if m:
            side, oid, px, sz, wait, a0, net, pnl = m.groups()
            self.tree.insert(
                "",
                0,
                values=(side, oid, px, sz, wait, a0, net, pnl),
                tags=("buy" if side == "buy" else "sell",),
            )
            kids = self.tree.get_children()
            if len(kids) > 500:
                self.tree.delete(kids[-1])
            self.pnl.append(float(pnl))
            return
        self.log.insert("end", line + "\n")
        if int(self.log.index("end-1c").split(".")[0]) > 2000:
            self.log.delete("1.0", "500.0")
        self.log.see("end")
        self.parse_stats(line)

    def parse_stats(self, line):
        s = self.sv
        m = re.search(r"submitted=(\d+) accepted=(\d+) rejected\(ALO\)=(\d+) canceled=(\d+)", line)
        if m:
            for k, val in zip(("submitted", "accepted", "rejected", "canceled"), m.groups()):
                s[k].set(val)
        m = re.search(r"fills: events=(\d+) filled_while_cancel_in_flight=(\d+) order_fill_rate=([\d.]+)%", line)
        if m:
            s["fills"].set(m.group(1))
            s["cif"].set(m.group(2))
            s["fill_rate"].set(m.group(3) + "%")
        m = re.search(r"avg queue wait to fill: ([\d.]+) ms", line)
        if m:
            s["queue_wait"].set(m.group(1))
        m = re.search(r"avg initial queue ahead at accept: ([\d.]+)", line)
        if m:
            s["init_ahead"].set(m.group(1))
        m = re.search(r"position: net=([-\d.]+).*realized=([-\d.]+).*TOTAL=([-\d.]+) USD \| volume=\$([\d.]+)", line)
        if m:
            s["net"].set(m.group(1))
            s["realized"].set(m.group(2))
            s["total"].set(m.group(3))
            s["volume"].set("$" + m.group(4))
        m = re.search(r"markout\s+(\d+)s: avg ([+-][\d.]+) bps", line)
        if m and ("mo" + m.group(1)) in s:
            s["mo" + m.group(1)].set(m.group(2) + " bps")

    def draw(self):
        c = self.canvas
        c.delete("all")
        w, h = c.winfo_width(), c.winfo_height()
        d = self.pnl
        if len(d) < 2 or w < 10:
            return
        step = max(1, len(d) // 600)
        d = d[::step]
        lo, hi = min(d), max(d)
        rng = (hi - lo) or 1.0
        pts = []
        for i, y in enumerate(d):
            pts += [i / (len(d) - 1) * (w - 58) + 52, h - 10 - (y - lo) / rng * (h - 20)]
        c.create_line(*pts, fill="#1f77b4", width=2)
        c.create_text(4, 10, text="%.3f" % hi, anchor="w", font=("Consolas", 8))
        c.create_text(4, h - 10, text="%.3f" % lo, anchor="w", font=("Consolas", 8))


if __name__ == "__main__":
    app = App()
    app.tree.tag_configure("buy", foreground="#0a7a2f")
    app.tree.tag_configure("sell", foreground="#b02a2a")
    app.qtree.tag_configure("buy", foreground="#0a7a2f")
    app.qtree.tag_configure("sell", foreground="#b02a2a")

    def tick():
        app.draw()
        app.after(400, tick)

    tick()
    app.mainloop()
