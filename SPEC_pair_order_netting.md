# Pair-Order Netting Execution System — Implementation Brief

> **For Claude Code.** This is an implementation spec, not background reading.
> - Requirements use RFC-2119 keywords: **MUST**, **MUST NOT**, **SHOULD**, **MAY**. Treat MUST/MUST NOT as hard.
> - §3 is the domain model — build the types first.
> - §6 is the reference algorithm — implement it faithfully; do not "improve" the netting logic.
> - §5 invariants → write them as assertions / property tests.
> - §10 scenarios → write them as unit + integration tests with the exact numbers given.
> - §12 is **out of scope** — do **not** build it (no gold-plating).
> - Lines marked `⚠ DESIGN NOTE` are decisions to confirm with the human before relying on them.

---

## 0. Stack

**Unspecified.** Infer language/framework/test runner from the existing repo. If the repo is
empty or ambiguous, ask before scaffolding. The pseudocode below is language-agnostic;
translate idiomatically. Everything in §4 (External Ports) **MUST** be behind interfaces so the
core engine is testable with in-memory fakes and no live venue.

---

## 1. Context (one paragraph)

Multiple alpha models emit **pair (spread) orders** — two-leg instructions (e.g. *buy 4 BTC /
sell 4000 ETH*) worked as **TWAPs** over a model-chosen horizon (2–5 integer minutes). The system
executes them while **trading as little as possible**: it holds **one consolidated TWAP per leg**
and **crosses opposing flow internally** instead of sending it to the market. Each model is graded
independently for capital allocation, so the system MUST produce a defensible per-model fill price,
not just a correct desk-level position. One spread pair at a time (e.g. BTC-ETH); netting is
**per-leg within that pair**.

---

## 2. Hard Constraints (these dominate design)

- **HC1 — One working TWAP per leg** (the *consolidated trail*), except the single carve-out in §7.
- **HC2 — Cross opposing flow internally** rather than trade it.
- **HC3 — Per-leg netting with independent `min()` per leg.** Models MAY send **different ratios**
  per leg, so spread-unit netting is invalid. Legs net independently.
- **HC4 — Absolute-target sizing, never delta-chaining** (self-corrects against non-linear
  third-party fills and the cancel/replace gap).
- **HC5 — Cancel-only.** The venue does **not** support replace. Every change is
  *cancel-both-legs* + *submit-two-fresh*.

---

## 3. Domain Model (build first)

### Enums
```
Side        = BUY | SELL
OrderState  = ACTIVE | PROTECTED | COMPLETE | DONE_WITH_SHORTFALL
LegId       = BTC | ETH          # generic: leg A / leg B of the configured pair
```

### Entity: `Order` (a single model's pair order)
| Field | Type | Notes |
|---|---|---|
| `order_id` | id | unique |
| `arrival_seq` | int | **stable, monotonic** arrival ordering; drives FIFO. MUST be deterministic within a minute window. |
| `arrival_ts` | time | wall-clock arrival |
| `start_ts` | time | execution start = window close (`:05`); see §8 |
| `horizon_s` | int | TWAP duration in seconds (integer minutes × 60) |
| `legs` | map<LegId, LegTarget> | one entry per leg |
| `state` | OrderState | |
| `member_models` | list<model_id> | a placed order MAY group many models (§9 dust) |

### Entity: `LegTarget` (per leg of an order)
| Field | Type | Notes |
|---|---|---|
| `side` | Side | |
| `qty` | decimal | absolute target quantity for this leg |
| `filled_qty` | decimal | cumulative actual fills (from websocket true-up) |
| `vwap_px` | decimal | cumulative actual avg price (from websocket) |
| `crossed_qty` | decimal | quantity matched internally at mid |
| `crossed_notional` | decimal | Σ crossed_qty × cross_mid (for blended pricing) |

### Entity: `ConsolidatedTrail` (per leg, the live venue order)
| Field | Type | Notes |
|---|---|---|
| `leg` | LegId | |
| `venue_order_id` | id\|null | null when no trail working |
| `side` | Side | net residual side |
| `qty` | decimal | net residual quantity currently working |
| `end_ts` | time | this slice's horizon end (the next breakpoint, true wall-clock) |
| `contributing_order_ids` | list<id> | ACTIVE orders whose flow this trail represents |

### Entity: `StandaloneProtectedOrder` (per leg, carved out — see §7)
A venue TWAP for one PROTECTED order's remaining quantity on one leg. **Never cancelled.**
Tracks its own `venue_order_id`, `side`, `qty`, `end_ts` (MAY overrun), and `owner_order_id`.

### Signed target curve (the core abstraction)
For each leg independently, every contributing order `i` has a **signed cumulative target**:
```
signed_target_i(t, leg) = sign(side_i) · qty_i · min( elapsed_i(t) / horizon_i , 1 )
```
where `sign(BUY)=+1`, `sign(SELL)=-1`. Desk pacing is **linear by policy** (HC4). The system
**MUST NOT** attempt to predict the third-party algo's fill curve; it only **reads** realized fills
and reconciles at each boundary.

---

## 4. External Ports (interfaces — MUST be mockable)

```
interface VenuePort:
    submit_twap(leg, side, qty, horizon_s) -> venue_order_id      # native TWAP, parent-level
    cancel(venue_order_id) -> ack                                 # p99 < 400ms; replace NOT supported

interface MarketDataPort:
    bbo(leg) -> (best_bid, best_ask)                              # for synced mid

interface FillsPort:                                             # websocket stream
    cumulative(venue_order_id) -> (filled_qty, avg_px)           # real-time cumulative fills + avg px

interface ClockPort:
    now() -> time
    at(ts, callback)                                             # schedule a breakpoint
```

`min_lot(leg)` and the BBO snapshot policy live behind config. The engine core depends only on
these ports.

---

## 5. Invariants (write as assertions / property tests)

- **INV1 — Trail uniqueness.** At most **one** ACTIVE `ConsolidatedTrail` per leg. (Carved-out
  `StandaloneProtectedOrder`s are the only permitted extra venue orders per leg; §7.)
- **INV2 — Per-order quantity conservation.** Over an order's life, `Σ(crossed_qty + market-filled)`
  on each leg **MUST** equal its `qty` (± one `min_lot` of dust). No double-fills.
- **INV3 — No drift (HC4).** *Property test:* run a re-solve sequence with **arbitrary** fill timing
  (ahead/behind schedule, gaps). Each order's final filled quantity **MUST** equal its target
  (± dust). Residual at any re-solve **MUST** be computed as `target − actual`, never incrementally.
- **INV4 — Cross symmetry.** For a given cross event on a leg, both matched sides settle at the
  **same** mid sampled at the **same** instant.
- **INV5 — Protected immutability.** A `StandaloneProtectedOrder` is **never** cancelled or re-paced.
- **INV6 — Independent per-leg netting (HC3).** `cross_qty` for a leg **MUST** equal
  `min(total_buy_qty, total_sell_qty)` **computed for that leg alone**.
- **INV7 — Cross-completion rule.** An order transitions to COMPLETE via cross **iff** it is fully
  crossed on **every** leg it participates in.
- **INV8 — Protected exclusion.** A PROTECTED order's remaining quantity is **excluded** from the
  consolidated trail's target and netting. (It trades only via its own standalone order.)

---

## 6. The Re-Solve Algorithm (reference — implement faithfully)

Runs at every **change-event** (§8). All quantities come from §4 ports.

```
function resolve(now):
    # --- 1. INGEST -------------------------------------------------------
    new_orders = intake.drain_window()          # orders accumulated this minute, post 5s window
    live = active_orders ∪ new_orders            # PROTECTED/standalone orders are NOT here

    # --- 2. TRUE-UP (HC4) ------------------------------------------------
    for o in live:
        for leg in o.legs:
            (filled, avg) = fills.cumulative(trail[leg].venue_order_id, o)   # see attribution §8 for split
            leg.filled_qty = filled ; leg.vwap_px = avg
    # residual is ALWAYS target - actual, never a running delta

    # --- 3. CLASSIFY -----------------------------------------------------
    for o in live:
        if remaining_time(o, now) < 60s:
            o.state = PROTECTED                  # will be carved out below
        else:
            o.state = ACTIVE

    # --- 4. CANCEL the consolidated trail (ACTIVE portion only) ----------
    for leg in legs:
        if trail[leg].venue_order_id != null:
            venue.cancel(trail[leg].venue_order_id)     # cancel-only; HC5
    # NOTE: standalone protected orders are NOT cancelled (INV5)

    # --- 5. CARVE OUT newly-PROTECTED orders  ⚠ DESIGN NOTE --------------
    #   The trail blends multiple logical orders into ONE venue TWAP/leg.
    #   To "freeze" an order we must remove its remaining qty from the trail
    #   and run it as its OWN venue TWAP that is never touched again.
    #   This carve-out is what creates the tolerated <=2-trail overlap (§7).
    for o in live where o.state == PROTECTED:
        for leg in o.legs:
            rem = leg.qty - leg.filled_qty - leg.crossed_qty
            if rem > min_lot(leg):
                vid = venue.submit_twap(leg, leg.side, rem, remaining_time(o, now))
                register StandaloneProtectedOrder(leg, vid, owner=o)   # never cancelled
        # PROTECTED orders are now self-contained; EXCLUDE from steps 6-9 (INV8)
    active = [o for o in live if o.state == ACTIVE]

    # --- 6. NET, PER LEG, INDEPENDENTLY (HC3) ---------------------------
    for leg in legs:
        contributions = [ {order:o, side:o.legs[leg].side,
                           rem: o.legs[leg].qty - o.legs[leg].filled_qty - o.legs[leg].crossed_qty }
                          for o in active if leg in o.legs ]
        net_leg(leg, contributions)              # mutates crossed_qty, decides residual; see below

    # --- 7. COMPLETE fully-crossed orders (INV7) ------------------------
    for o in active:
        if for_all legs L in o.legs: o.legs[L].fully_crossed_this_resolve:
            o.state = COMPLETE                   # priced at its crossed mids (§8)

    # --- 8. RE-PACE residual + PLACE to next breakpoint -----------------
    breakpoint = min over (active orders' true horizon-ends, scheduled events)  # §8
    for leg in legs:
        (side, qty, owners) = residual[leg]
        if qty > min_lot(leg):
            trail[leg] = submit net residual:
                venue.submit_twap(leg, side, qty, horizon = breakpoint - now)
            trail[leg].contributing_order_ids = owners
        else:
            mark sub-lot remainder as dust (§9); trail[leg] = empty

    # --- 9. SNAPSHOT prices for attribution -----------------------------
    record(crossed mids, market marks, timestamps)
```

### `net_leg` (the part most likely to be implemented wrong)
```
function net_leg(leg, contributions):
    buys  = [c for c in contributions if c.side == BUY  and c.rem > 0]
    sells = [c for c in contributions if c.side == SELL and c.rem > 0]
    total_buy  = Σ c.rem for c in buys
    total_sell = Σ c.rem for c in sells
    cross_qty  = min(total_buy, total_sell)

    mid = (marketdata.bbo(leg).bid + marketdata.bbo(leg).ask) / 2   # ONE snapshot, this instant

    # FIFO match buys against sells, oldest arrival_seq first, up to cross_qty.
    # Assign each matched order `crossed += matched_amount` at price `mid`
    # (accumulate crossed_notional += matched_amount * mid).
    fifo_match(buys, sells, cross_qty, price=mid)

    # mark per-leg full-cross
    for c in contributions:
        c.order.legs[leg].fully_crossed_this_resolve = (c.order matched its entire c.rem)

    # residual = the leftover on the larger side
    net = total_buy - total_sell
    if   net > 0: residual[leg] = (BUY,  net,  owners = buys  with uncrossed rem)
    elif net < 0: residual[leg] = (SELL, -net, owners = sells with uncrossed rem)
    else:         residual[leg] = (none, 0, [])
```

⚠ **Mixed-ratio caveat (must be representable).** With different ratios an order can be the
*larger* side on one leg and the *smaller* side on the other. It is then **not** fully crossed →
it is **not** COMPLETE; it ends up working a **single naked leg** while its other leg was fully
crossed. The `Order`/attribution model **MUST** be able to represent *"crossed-complete on leg A,
still-working on leg B."* Do not collapse this back into spread units.

### Residual ownership with multiple same-side owners
If the residual side has >1 uncrossed order, they **share** the residual leg **pro-rata by scheduled
participation** (same rule as concurrent same-side fills, §8). The single-order case ("larger-leg
order owns it") is the degenerate case.

---

## 7. The Carve-Out / 2-Trail Overlap (HC1 exception)

HC1 (one trail/leg) and the freeze rule are in direct tension. Resolution: **the freeze wins; a
brief overlap is tolerated.**

- When an order crosses **< 60 s remaining**, at that re-solve its remaining per-leg quantity is
  **carved into its own standalone venue TWAP** (§6 step 5) and **excluded** from the new
  consolidated trail (INV8).
- A standalone protected order is **never cancelled or re-paced** (INV5) and **MAY overrun** its
  wall-clock end.
- This yields **up to one extra venue order per leg** during the protected order's final < 60 s.
  With sparse arrivals this is rare and brief.

### Consequence — accepted anti-netting (confirmed decision)
If a protected order is buying a leg and a newly-arrived order sells the same leg, the freeze is
**honored** and the two trade **opposite directions simultaneously** for the overlap. This pays the
spread on both — the exact anti-netting the system otherwise avoids — but the clip is tiny (< 60 s of
a 2–5 min order) and leg risk is accepted. **The < 60 s freeze is unconditional; it is NOT overridden
by opposing flow.**

⚠ **DESIGN NOTE (confirm).** Two design points realize the agreed *behavior* but were not explicitly
specified as *mechanism* in the discussion: (a) carve-out into a standalone venue TWAP as above;
(b) if **multiple** orders go protected in the same re-solve, each becomes **its own** standalone
order (clean attribution, clean pacing), which can briefly exceed two venue orders per leg. Combining
them into one protected trail is a possible optimization but is **not** the default. Confirm (a) and
(b) before relying on them.

---

## 8. Clock, Triggers, Attribution

### Triggers (event-driven, not a fixed tick)
Signals are produced **only on minute boundaries**. At the top of each minute there is a **5-second
accumulation window**; the batch begins at **`:05`**. The engine re-solves **only on a change**:
- **new-order event** (≥1 new signal this minute, acted on at `:05`), or
- **horizon-end event** (an ACTIVE order reaches its TWAP end).

Most minutes have no new signal → the engine does **nothing**; the existing trail keeps running.

### Clock semantics (MUST)
- A TWAP placed at `M:05` with horizon `n` runs to `(M+n):05` — **full horizon from start**; horizons
  are **NOT** snapped to the minute. The grid drifts by the 5 s.
- Surviving orders' horizon-ends are tracked at their **true wall-clock time** (carrying the
  accumulated offset). A mid-flight re-slice runs to the **next breakpoint** at its true wall-clock
  time — **never** snapped to `:00`.
- **Why (MUST-preserve):** each model is graded on HLC/3 over **its** horizon window. Snapping a
  horizon-end desynchronizes the benchmark window from the fill window and injects benchmark error.
- **Two horizons, do not conflate:**
  - *placed-slice horizon* = time to the **next breakpoint** (soonest-ending ACTIVE order).
  - *trail lifetime* = extends to the **longest-horizon** ACTIVE order.
  - "Slice to nearest breakpoint, re-submit there" is how max-lifetime consolidation is implemented.

### Attribution / pricing (MUST)
An order's reported fill price is the quantity-weighted blend of three sources:
1. **Crossed quantity** → the synced BBO-mid at the cross instant (INV4; fair to both sides).
2. **Market-worked quantity** → the order's realized TWAP VWAP from the websocket.
3. **Protected-tail quantity** → the standalone order's **own** fills (no cross, no allocation).

- **Cross allocation = FIFO** by `arrival_seq` (which orders get crossed at mid).
- **Concurrent same-side fills = pro-rata by scheduled participation** — **NOT** stream-FIFO.
  (Stream-FIFO would let one order's clock expire before the queue reaches it, breaking its horizon.)
  When the consolidated trail blends several same-side ACTIVE orders into one venue TWAP, decompose
  that venue order's fills back to contributors pro-rata. *The true-up in §6 step 2 MUST apply this
  split when reading `fills.cumulative` for a blended trail.*
- These two allocations are **different and both required**: **FIFO for the cross, pro-rata for
  concurrent same-side**.

### Benchmark (informational — engine is agnostic)
Each model is graded vs **internal TWAP = average of HLC/3 over its horizon**, over a **2–3 month**
window. Per-event tracking error from the instant-mid cross is **tolerated** (zero-mean over the long
window; arrivals are sparse). `[OPS]` The **exact HLC/3 definition** (1-min bars averaged vs a single
`n`-min bar; trade prints vs mid; per-leg→spread combination) lives in the grading layer — **the
execution engine does not implement it.**

---

## 9. Dust & Exceptional Fills (MUST)

- **Under-fill dust.** If a residual falls **below `min_lot`**, mark the order
  `DONE_WITH_SHORTFALL` (model left fractionally unhedged; sub-lot noise).
- **Grouped-order dust allocation = fixed-order FIFO.** When a placed order groups N models and some
  quantity dusts out, the **last** model (by fixed order, e.g. the 100th) bears the shortfall. Fixed,
  not rotated — sub-lot size makes systematic disadvantage negligible.
- **Over-fill (algo overshoots target).** Exceptional path, **per leg**: emit a **CRITICAL alert** for
  manual square-off via exchange GUI. The system **MUST NOT** auto-trade out of an overshoot.
  `[OPS]` Alert payload **MUST** include: **leg**, **signed filled-vs-target delta**, and the **order
  group**, so the operator can square off without reconstructing the clip.

---

## 10. Test Scenarios (turn each into a test; numbers are the assertions)

> Prices written `P_*` are not fixed inputs — assert the **quantity splits, ownership, and state
> transitions** exactly (deterministic), and assert each order's price equals the documented VWAP
> blend of the marked components.

### S1 — Same side, consolidation (execution-neutral)
- `T0`: spread BUY, 5 min. `T0+1m`: same-side spread BUY, 3 min.
- Expect: both ACTIVE; per-leg targets **sum**; near-term slice paces to nearest breakpoint, tail to
  the longer order's end. **Market-traded quantity unchanged** vs running both concurrently
  (assert: combined slice rate == sum of the two per-minute rates). Open-order count reduced to 1/leg.

### S2 — Opposite side, new order **smaller** than remaining (Case 2)
- `T0`: spread BUY 5 BTC / 5000 ETH, 5 min. `T0+1m`: spread SELL 2 BTC / 2000 ETH, 2 min.
- At re-solve, order 1 remaining = 4 BTC / 4000 ETH (assume 1 BTC / 1000 ETH filled).
- BTC: cross `min(4,2)=2` @ mid; residual **BUY 2**, owner **order 1**. order 2 fully crossed on BTC.
- ETH: cross `min(4000,2000)=2000` @ mid; residual **BUY... (SELL side)** = order1 keeps 2000, owner order 1.
- order 2 fully crossed on **both** legs → **COMPLETE**. order 1 residual works its **remaining 4 min**.
- Price: order 1 = VWAP(early market 1 BTC @ `P_early`, cross 2 BTC @ `mid`, residual 2 BTC @ `P_resid`).
  order 2 = its crossed mids.

### S3 — Opposite side, new order **≥** remaining, net flips (Case 3)
- `T0`: spread BUY 5 BTC / 5000 ETH, 5 min. Filled 1 BTC / 1000 ETH by `T0+1m`.
- `T0+1m`: spread SELL 5 BTC / 5000 ETH, 5 min.
- BTC: buys=4 (o1), sells=5 (o2) → cross **4** @ mid; residual **SELL 1**, owner **order 2**; o1 fully crossed.
- ETH: sells=4000 (o1), buys=5000 (o2) → cross **4000** @ mid; residual **BUY 1000**, owner **order 2**; o1 fully crossed.
- order 1 fully crossed on **both** → **COMPLETE**. order 2 residual = SELL 1 BTC / BUY 1000 ETH over **5 min**.
- Price: order 1 = VWAP(1 @ `P_early` market, 4 @ `mid` cross). order 2 = VWAP(4 @ `mid` cross, 1 @ `P_resid` market).

### S4 — Same-minute arrival (no timing asymmetry)
- Two opposing orders both arrive in the **same** minute window → both fresh at `:05`.
- Expect: entire overlap crosses at **one** mid; **no** early-market leg for either side; symmetric.

### S5 — Mixed ratio, naked single-leg residual (HC3 stress)
- order 1: BUY 4 BTC / SELL 4000 ETH (1:1000). order 2: SELL 4 BTC / BUY 3600 ETH (1:900). Both fresh, 5 min.
- BTC: cross `min(4,4)=4` @ mid → **net 0, no BTC market trade**; both fully crossed on BTC.
- ETH: cross `min(4000,3600)=3600` @ mid; residual **SELL 400**, owner **order 1**.
- Expect: order 2 COMPLETE (fully crossed both legs). order 1 = crossed-complete on BTC, **still working a
  naked SELL 400 ETH** (assert the half-complete/half-working representation exists).

### S6 — Protected freeze + carve-out + anti-netting (§7)
- order 1: BUY 3 BTC, 2 min, started `12:00:05` → at `12:01:05` it has **< 60 s** left.
- `12:01:00`: order 2 SELL 5 BTC arrives, acted `12:01:05`.
- Expect: order 1 → **PROTECTED**, carved into a **standalone** BTC TWAP for its remainder, **not cancelled**,
  **excluded** from netting (INV8). order 2 placed as the consolidated trail SELL. Assert **two BTC venue
  orders** coexist briefly and they trade **opposite directions** (anti-netting tolerated). order 1 priced at
  its **standalone** fills for the protected tail.

### S7 — No-drift property test (HC4 / INV3)
- Random sequence of re-solves with fill amounts drawn ahead/behind linear schedule, plus a simulated
  ≤400 ms cancel gap. Assert every order's final filled qty == target (± `min_lot`), and that no residual
  was ever computed as a running delta.

### S8 — Dust shortfall allocation (§9)
- One placed order groups 100 models, residual dusts below `min_lot`. Assert the **last** model bears the
  shortfall; models 1..99 fully allocated; order → `DONE_WITH_SHORTFALL`.

### S9 — Overshoot alert (§9)
- Simulate a leg fill exceeding target. Assert: **CRITICAL** alert emitted **per leg**, payload contains
  `{leg, signed_delta, order_group}`, and **no** auto-squaring trade is issued.

---

## 11. Build Order (suggested task breakdown)

1. **Domain types + enums** (§3).
2. **External ports + in-memory fakes** (§4): fake venue (records submit/cancel, simulates fills),
   fake market data (scriptable BBO), fake fills feed, controllable clock.
3. **Target curve + linear pacing** (§3, HC4): `signed_target`, `remaining = target − actual`.
4. **`net_leg`** (§6): cross + FIFO match + residual + per-leg full-cross flag. **Test heaviest** (S2–S5).
5. **Re-solve orchestration** (§6 steps 1–9): true-up, classify, **carve-out**, net, complete, re-pace, place, snapshot.
6. **Trigger scheduler** (§8): merged timeline of {new-order windows, horizon-ends}; `:05` window; do-nothing minutes.
7. **Attribution/pricing** (§8): FIFO cross allocation, pro-rata concurrent split in true-up, standalone protected pricing, VWAP blend. Test S1–S6.
8. **Dust** (§9): fixed-order FIFO shortfall. Test S8.
9. **Overshoot alerting** (§9). Test S9.
10. **Integration tests** from §10 end-to-end against the fakes; property test S7.

---

## 12. OUT OF SCOPE — do NOT build

- **Cross-spread leg netting.** Netting is **per-pair only**. BTC in BTC-ETH and BTC in BTC-SOL are
  **not** netted; opposite BTC orders across spreads may run simultaneously. Accepted.
- **Leg atomicity / combo orders.** Legs are two independent venue orders; the ≤400 ms non-atomic
  cancel/replace exposure is **accepted** — do not add hedging machinery for it.
- **Size-based "leave it alone" threshold.** v1 re-solves on **every** change; the only skip condition
  is the time-based freeze. Do not add a size-delta threshold.
- **HLC/3 benchmark computation.** Lives in the grading layer; the engine is agnostic.
- **Rotating/randomizing the dust-absorbing model.** Fixed order only.
- **Auto square-off of overshoots.** Alert + manual GUI only.

---

## 13. Accepted Risks (document in code comments where relevant; do not mitigate)

1. Non-atomic two-leg cancel/replace (cancel p99 < 400 ms + submit) → transient one-leg exposure once
   per re-solve per active spread.
2. Cross-spread opposite legs (per-pair netting only).
3. Anti-netting against PROTECTED flow for < 60 s (§7).
4. Naked single-leg residuals under mixed ratios (§6, S5).

---

## 14. Glossary

- **Consolidated trail** — the single venue TWAP per leg representing the net of all ACTIVE orders.
- **Breakpoint** — the next event time (soonest ACTIVE horizon-end or new-order window); a placed slice runs to it.
- **Carve-out** — splitting a now-PROTECTED order's remainder into its own untouched venue TWAP (§7).
- **Cross** — internal match of opposing flow at the synced BBO-mid; never touches the order book.
- **True-up** — reading websocket cumulative fills and resetting each order to actual before re-solving (HC4).
- **Synced mid** — `(best_bid + best_ask)/2` per leg, sampled once at the re-solve instant, same timestamp across legs.

---

*End of brief.*
