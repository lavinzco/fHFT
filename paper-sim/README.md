# paper-sim

Paper-trading simulator for `bulk-us500-mm` and `arcus-rwa-mm`. It reuses their real quote engines. Instead of sending orders, it simulates the queue behind each ALO order (post-only limit order) with a queue-position model.

No keys are needed and no orders are sent. It only reads public market data.

## Layout
- `src/sim.rs`: venue-agnostic matching and queue core (`PaperExchange`).
- `src/synth.rs`: deterministic synthetic market, for running without a network.
- `src/bin/sim_bulk.rs` (binary `paper_bulk`): reuses `bulk-us500-mm`'s `quote_engine`, `orderbook` and `config` via `#[path]`. The live feed is the BULK WS `l2Snapshot`, `l2Delta` and `trades` channels.
- `src/bin/sim_arcus.rs` (binary `paper_arcus`): reuses `arcus-rwa-mm`'s `compute_quotes_dual_anchor`, `ArcusMarketStore`, `BulkMarketStore` and `config`. The live feed is the Arcus public WS (BBO, trades, guards) plus BULK.
- `gui/paper_gui.py` & `gui/run_gui.bat`: desktop GUI (Python standard library `tkinter`, zero extra dependencies) for picking venue/symbol, tuning latency/cancel-model/speed, and viewing live BBO, resting-order queue progress, PnL curve, and fills.

## Queue model
1. An order becomes active `submit_latency_ms` after submission. If it would cross the book at that moment it is rejected as ALO (post-only); otherwise it joins the back of the queue and `ahead` is set to the visible size at that price.
2. A public trade at our price first reduces `ahead`; once `ahead` is 0 we are filled. A trade through our price fills us in full.
3. A level size decrease that trades do not explain is treated as cancels and moves us forward, per `--cancel-model`:
   - `conservative`: cancels never move us forward (pessimistic).
   - `proportional`: cancels move us forward in proportion to `ahead` over the level size (default).
   - `optimistic`: all cancels happen in front of us.
4. Cancels take `cancel_latency_ms` to take effect. During that window the order can still be filled, and the report counts these fills.
5. The report covers fill rate, average initial queue, queue wait, PnL, fees or rebates, and 1s, 5s and 30s markouts. Each order and fill is also written to a JSONL log (`logs/paper_*.jsonl`).

## Run

### Desktop GUI
Double-click `gui/run_gui.bat`, or run:
```bash
python gui/paper_gui.py
```
Select the venue (`BULK` or `Arcus`), pick or type any symbol, choose `synthetic` or `live`, and click **开始模拟**.

### CLI
Build once from a shell with the MSVC environment (`vcvars64.bat`), then run:
```bash
cargo build --release
./target/release/paper_bulk  --mode synthetic --symbol US500-USD --duration-secs 600 --speed 20
./target/release/paper_bulk  --mode live --symbol US500-USD --duration-secs 3600
./target/release/paper_arcus --mode synthetic --symbol MSTR-USD --duration-secs 600 --speed 20
./target/release/paper_arcus --mode live --symbol MSTR-USD --duration-secs 3600
cargo test --lib   # queue-model unit tests
```

## Limitations
- `paper_bulk` reuses only the pure quoting function (`compute_quotes_with_defense`). It does not include the reference-feed (Lighter/HL) defenses, post-fill cooldown, token buckets or `RiskGuard`.
- Arcus public data has only the top of book, and its trades carry no size. Queue modelling is therefore at the top level only, and trade volume is inferred from BBO size drops that coincide with trades.
- BULK's trade `side` flag is unverified, so fills are decided by price only.
- If a delta arrives before its matching trade, that decrease is briefly counted as a cancel, which slightly overstates queue advance.
- Our own orders do not impact the simulated market.
- The synthetic market is only for checking the pipeline. Its PnL numbers mean nothing.
