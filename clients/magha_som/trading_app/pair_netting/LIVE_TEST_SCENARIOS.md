# Pair-Netting Engine — Live Test Scenario Catalog (v1)

Comprehensive scenarios for testing the live system (`ZMQ_SERVER.py` + `PairNettingRunner` +
`PairNettingEngine`) against the TreadFi testnet. Spec refs (S1–S9) map to
`SPEC_pair_order_netting.md` §10. Status notes like *(Verified 2026-07-02)* refer to runs already
performed during integration.

## Scope decisions (confirmed)
- **Grouping = A:** each model's order reaches the engine individually; per-leg netting across
  orders IS the grouping. Per-model attribution is native (`arrival_seq` FIFO for the cross,
  pro-rata for the shared trail).
- **Cancels: out of scope v1** (spec has no client-cancel; orders run to horizon). Documented gap.
- **Restart/recovery: known limitation** (engine state in-memory; a restart orphans the working
  combo until its slice ends). Tested in a later phase.
- All orders use `account=IntegrationTesting`, tiny quantities (BTC ~0.004–0.02; ETH proportional).

## Config prerequisites (verified 2026-07-02)
1. `grouping_order_params`: `interval=60, offset=5` ✓.
2. Durations: most keys 180s; **300s available on `BTC_ETH_5T_SHORT`, `BTC_ETH_60T_SHORT`,
   `BTC_ETH_1440T_SHORT`** — this gives the 180/300 mix the multi-horizon cases (L-A6/L-B1 tail)
   need. Note: the order_key only supplies exec params (duration/passiveness); direction comes from
   the order's side1/side2 fields, so a `_SHORT` key can be used on a buy-side order purely to get
   the 300s horizon.
3. Multi-pair case (L-F1): `BTC_BNB_5T_* = 180s` ✓.
4. SHM feed running; server started fresh per test session (a running server caches
   `mleg_params`/S3 config at startup — restart after any config change).

## How to read each case
- **Setup**: who sends what, when (times are window ticks; T0 = some `:05`).
- **Expect**: the RESOLVE/TICK log lines (grep `pair_netting` in the server log) + venue state
  (`GET /api/multi_orders/`) + attribution where relevant.
- **Priority**: P0 = must pass before go-live; P1 = important variant; P2 = hard to force live
  (already covered deterministically) or observational.

---

## A. Same-window arrivals (all orders in one accumulation window)

**L-A1 (P0) — Single order, baseline lifecycle.**
Setup: one model, `5T_LONG` BUY 0.01 BTC / SELL 0.16 ETH at T0.
Expect: RESOLVE at T0 with cross=0, ONE combo (BUY 0.01 / SELL 0.16, duration 180); do-nothing
TICKs at +1m/+2m; breakpoint RESOLVE at +3m → true-up → COMPLETE, `active=[]`, no new combo.
Venue: 1 combo, 100% filled. Attribution: 100% market VWAP, 0 crossed. *(Verified 2026-07-02.)*

**L-A2 (P0) — N same-side, consolidation at birth (user case1a; S1-at-T0).**
Setup: 3 models send `5T_LONG` in the same window: 0.006 / 0.01 / 0.004 BTC (ETH proportional).
Expect: ONE RESOLVE, cross=0, ONE combo BUY 0.02 BTC / SELL proportional — one venue order for
three models. At +3m breakpoint: all three COMPLETE together; per-model attribution = pro-rata
shares of the combo's VWAP (weights by scheduled pace = qty/180s each).
Venue: exactly 1 combo (never 3).

**L-A3 (P0) — Mixed directions same window (user case1b: 3 buys + 2 sells).**
Setup: same window: m1 BUY 0.010, m2 BUY 0.020, m3 BUY 0.010; m4 SELL 0.015, m5 SELL 0.005
(all BTC legs; ETH legs proportional & opposite).
Expect: cross = min(0.04, 0.02) = **0.02 per leg at one mid**; FIFO by arrival: m4+m5 fully crossed
→ **COMPLETE with zero venue footprint**; m1 (oldest buy) crossed first. Residual BUY 0.02 → ONE
combo owned pro-rata by the un-crossed buys. Venue: 1 combo for 0.02 BTC.
Attribution: m4/m5 price = pure mid; m1–m3 = blend(FIFO cross share @ mid, pro-rata market VWAP).

**L-A4 (P0) — Perfect offset: zero venue trade.**
Setup: same window: m1 `5T_LONG` BUY 0.008 / SELL 0.128; m2 `5T_SHORT` SELL 0.008 / BUY 0.128.
Expect: cross = full on both legs; `trail={None,None} vid=None`; **both COMPLETE in the same
resolve; NO venue order at all**. Both priced at the same mid (INV4).
Venue: nothing new appears. This is the purest demonstration of "trade as little as possible".

**L-A5 (P1) — Mixed ratios → naked leg (S5 live).**
Setup: same window: m1 BUY 0.008 BTC / SELL 0.128 ETH (1:16); m2 SELL 0.008 BTC / BUY 0.096 ETH (1:12).
Expect: BTC fully crossed both (net 0); ETH cross 0.096, residual SELL 0.032 owned by m1.
m2 COMPLETE; m1 half-complete (BTC done at mid) / half-working (naked ETH). The combo carries a
**dust BTC leg (1e-7)** + real ETH SELL 0.032 — verify the venue accepts the dust leg.
Attribution: m1 BTC = pure mid; m1 ETH = blend(cross @ mid, market).

**L-A6 (P1) — Different horizons, same window (two-horizons clock).**
Setup: m1 `5T_LONG` (180s) BUY 0.006; m2 `5T_SHORT`-keyed order (300s exec params) also **BUY**
0.005, same window (key only supplies the horizon; direction comes from the order's sides).
Expect: one combo sized at the SUM of per-minute rates over the slice to the **nearest** breakpoint
(m1's end, T0+3m): pace = 0.006/3 + 0.005/5 = 0.003/min → combo 0.009 BTC over 180s. At T0+3m
breakpoint: m1 COMPLETE; m2's tail (0.002) re-paced to its true end T0+5m as a new combo.
Two venue combos across the lifetime, never concurrent. No end-time snapped to :00.

**L-A7 (P1) — Sub-lot order → immediate shortfall.**
Setup: one order with qty below min_lot (e.g. BUY 0.000001 BTC / proportional ETH).
Expect: no combo; order → DONE_WITH_SHORTFALL at its first resolve. Venue: nothing.

## B. Staggered arrivals (multi-window; user case2 family)

**L-B1 (P0) — Same side +1 min: mid-flight consolidation (S1 proper).**
Setup: m1 `5T_LONG` BUY 0.009 at T0. At T0+1m, m2 `5T_LONG` BUY 0.006.
Expect: RESOLVE at T0 (combo BUY 0.009/180s). RESOLVE at T0+1m: **cancel combo #1**
(atomic both legs), true-up m1's partial fills pro-rata; m1 residual ≈ 0.006, m2 = 0.006;
combined pace = 0.006/2min + 0.006/3min = 0.005/min → new combo 0.010 over the 2-min slice to
m1's end. At m1's breakpoint (T0+3m): m1 COMPLETE, m2 tail re-paced to T0+4m.
Venue: cancelled combo shows CANCELED with partial fills; ≤1 active combo at any instant (INV1).

**L-B2 (P0) — Opposite smaller +1 min (S2 live).** *(Verified 2026-07-01/02 with 0.01 vs 0.006.)*
Setup: m1 `5T_LONG` BUY 0.01 at T0 (fills ~1/3 by +1m). At T0+1m, m2 `5T_SHORT` SELL 0.006.
Expect: cancel trail; cross = min(m1_residual, 0.006) at one mid; m2 fully crossed → COMPLETE
(zero venue footprint); residual combo = the leftover BUY. m1 attribution = blend(early market,
cross mid, later market).

**L-B3 (P0) — Opposite larger +1 min: net flips (S3 live).**
Setup: m1 `5T_LONG` BUY 0.006 at T0. At T0+1m, m2 `5T_SHORT` SELL 0.012 (≥ m1's remaining).
Expect: cross = m1's full residual → **m1 COMPLETE mid-flight**; residual flips to SELL owned by
m2; new combo SELL (0.012 − cross) paced over m2's full 3 min. Venue: combo #1 CANCELED partial;
combo #2 SELL side.

**L-B4 (P1) — Exact-offset arrival: cancel + nothing new.**
Setup: m1 BUY 0.009 at T0; at T0+1m m2 SELLs exactly m1's remaining (~0.006 — send after checking
fills, or accept ±dust).
Expect: cancel combo #1; cross consumes both fully → both COMPLETE; `vid=None` — **no replacement
combo**. Venue: only the cancelled partial. (Sizing needs the live fill state; treat qty as
approximate and accept DONE_WITH_SHORTFALL ±dust.)

**L-B5 (P1) — Rolling consolidation: arrivals at T0, +1m, +2m.**
Setup: three same-side `5T_LONG` orders one window apart (0.009 / 0.006 / 0.006).
Expect: three RESOLVEs, each cancel+replace into ONE combo (INV1 held throughout); breakpoints at
each order's true end (T0+3, +4, +5) shrink the trail stepwise; every order's final filled ==
target ± dust (HC4 under repeated cancel/replace — the live analogue of S7).

**L-B6 (P1) — Flip-flop: BUY at T0, SELL at +1m, BUY at +2m.**
Setup: m1 LONG 0.008; m2 SHORT 0.008 at +1m; m3 LONG 0.006 at +2m.
Expect: at +1m cross flips/kills most flow; at +2m m3 nets against whatever SELL residual remains.
Assert: no resolve ever emits more than one working combo; every terminal order priced at its blend.

## C. Protected / carve-out (final-minute freeze; S6 family)

**L-C1 (P0) — S6 live: carve-out + anti-netting.**
Setup: m1 `5T_LONG` BUY 0.009 at T0. At **T0+2m** (m1 has exactly 1 min left), m2 `5T_SHORT`
SELL 0.012 arrives.
Expect: RESOLVE at +2m: m1 → PROTECTED (remaining ≤ 1 min), its residual carved into a
**standalone combo that is never cancelled**; m1 EXCLUDED from netting (INV8) → **no cross**;
m2 placed as the consolidated combo. **Two ACTIVE venue combos briefly, opposite directions on
BTC** (anti-netting tolerated §7). m1's tail priced on the standalone's own fills.
Venue: two active combos; the standalone runs to m1's true end (may overrun); only the trail is
ever cancelled afterwards.

**L-C2 (P1) — Two orders protected in the same resolve.**
Setup: m1 LONG 0.006 and m2 LONG 0.004 both at T0; at T0+2m, m3 SHORT 0.010 arrives.
Expect: m1 AND m2 each carved into **their own** standalone combo (confirmed design: one per
protected order) → up to 3 live combos for one resolve (2 standalone + m3's trail).

**L-C3 (P2, watch item) — Residual at exact horizon-end → ~0s standalone.**
Setup: force slow fills (large passiveness key or unlucky market): m1 reaches its breakpoint
resolve with residual > min_lot; `remaining ≈ 0` → carve-out submits a standalone with duration
≈ 0s. **Known edge:** venue may reject a 0s TWAP → CRITICAL `submit_combo FAILED` log, remainder
unworked. Decide hardening (floor standalone duration at e.g. 30–60s) based on what we observe.

## D. Fill-path / true-up

**L-D1 (P0) — True-up drives completion (no over-trade).** *(Verified 2026-07-02.)*
Covered by L-A1/L-B1: at every later resolve the residual must equal target − actual (watch the
RESOLVE trail sizes vs venue `pct_filled`); an order whose fills covered its target must COMPLETE
with `vid=None`, never re-placed.

**L-D2 (P1) — Ahead/behind schedule self-correction.**
Setup: run L-B1 and compare: if combo #1 filled FAST (>1/3 by +1m), the +1m re-slice must be
SMALLER; if it filled slow/zero, LARGER (bounded by residual). Verify from consecutive RESOLVE
lines + venue fills. This is the live analogue of S7's ahead/behind property.

**L-D3 (P2) — Fills landing in the cancel→submit gap.**
Uncontrollable live; covered deterministically (S7). Watch: venue's CANCELED combo final
`executed_qtys` vs the engine's trued-up totals at the NEXT resolve — any late fill must appear in
the next true-up (cumulative read, not delta).

## E. Terminal & exceptional

**L-E1 (P2) — Dust shortfall (S8-degenerate).**
Hard to force with real fills. Approximation: L-B4's exact-offset leaves ±sub-lot remainders →
expect DONE_WITH_SHORTFALL, no combo for the dust. Full S8 (100-model group, last bears dust)
remains deterministic-only under grouping=A.

**L-E2 (P2) — Overshoot alert (S9).**
Cannot be forced on demand (venue must overfill). Standing watch during ALL runs: any
`pair_netting_alert` CRITICAL overshoot log must carry `{leg, signed_delta, order_group}` and be
followed by NO opposite-side order (no auto-square). Deterministic S9 remains the primary proof.

**L-E3 (P1) — Venue rejection surfaced.**
Setup: send an order whose residual violates venue precision (e.g. BTC qty with >8 decimals after
netting, or notional below venue minimum ~50 USDT on the residual).
Expect: single-endpoint 4xx surfaced as `submit_combo FAILED http=…` CRITICAL log (batch would
have swallowed it); engine state consequence documented (trail recorded but nothing working —
known gap: no submit-failure recovery in v1; decide hardening after observing).

**L-E4 (P1) — Unknown order_key rejected at intake.**
Setup: send with `order_key="BTC_ETH_5T_TYPO"`.
Expect: `no mleg params for order_key=…` CRITICAL; order dropped; engine untouched; ZMQ reply
still SUCCESS (known v1 behavior — the alpha is NOT notified; note as gap).

## F. Multi-pair & isolation

**L-F1 (P1) — Two pairs concurrently.**
Prereq: `BTC_BNB_5T_*` durations set. Setup: interleave BTC-ETH and BTC-BNB orders in the same
windows (LONG each, then a SHORT on one pair only).
Expect: two independent engines (`created pair engine` twice), separate combos, netting ONLY
within each pair (BTC flow in BTC-ETH never nets against BTC flow in BTC-BNB — §12); heartbeat
lists both pairs with their own breakpoints.

**L-F2 (P1) — LONG & SHORT keys land in ONE pair engine.** *(Verified 2026-07-01.)*
`BTC_ETH_5T_LONG` + `BTC_ETH_5T_SHORT` cross inside the same engine (engine keyed by symbol pair,
not order_key).

## G. Timing & boundary edges

**L-G1 (P1) — Arrival straddling the tick.**
Setup: send one order at :04.5 and one at :05.5 (script two sends around a tick).
Expect: first acted THIS tick, second buffered to the NEXT tick (pending=1 in the TICK line);
deterministic arrival_seq ordering.

**L-G2 (P1) — Breakpoint coincides with a new-order tick.**
Setup: m1 at T0 (breakpoint T0+3m); m2 sent to arrive in the T0+3m window.
Expect: ONE resolve at T0+3m handling both (`due_new=True due_bp=True`), not two; m1 settles,
m2 becomes the new trail.

**L-G3 (P2, expected behavior) — Sub-second breakpoint offset.**
The TICK at the breakpoint minute may log `due_bp=False` (tick fires ~40ms before the sub-second
breakpoint) and the RESOLVE lands ~0.5s later — observed 2026-07-02, correct; documented so no one
reads it as a miss.

## H. Operational (observational; gaps documented, not fixed in v1)

**L-H1 (P1) — SHM BBO unavailable.** Stop/pause the SHM feed briefly with pending orders.
Expect: `skip resolve …: bbo unavailable` WARNING each tick; orders stay pending; normal resolve
on feed return. (Guard added 2026-07-02.)

**L-H2 (P2) — WS drop/reconnect mid-combo.** Fills are cumulative snapshots, so the next update
after reconnect self-heals the true-up. Watch `ws_client` reconnect logs during any long run.

**L-H3 (documented gap) — Restart with active orders.** Engine state lost; working combo runs to
its slice end unattended (≤ breakpoint horizon); no true-up after restart. Recovery = later phase.

**L-H4 (documented gap) — Client cancel.** `CANCEL_ORDER` requests do not reach the engine in v1;
orders run to horizon per spec.

**L-H5 (P0, standing) — Zero legacy-path interference.** Throughout ALL runs: no
`place_grouping_orders` submissions, no WS `NoneType` crashes for new combos, heartbeat every
~60s, reconciler noise only for pre-fix historical combos.

## Suggested execution order (test sessions)
1. **Session 1 (P0 core):** L-A1 → L-A4 → L-A3 → L-B2 → L-B3 → L-B1 → L-C1, with L-H5 standing.
2. **Session 2 (P1 structure):** L-A2, L-A5, L-A6 (after 15T config), L-B5, L-B6, L-B4, L-C2,
   L-G1, L-G2, L-F2.
3. **Session 3 (P1/P2 ops):** L-E3, L-E4, L-A7, L-F1 (after BNB config), L-H1, L-D2; observe
   L-C3/L-E2 watches throughout.

Between sessions: verify the venue is flat (no active combos), restart the server for clean engine
state.

## SESSION 1 RESULTS (2026-07-02, testnet, server zmq5)

| Case | Result | Evidence |
|---|---|---|
| L-A1 | **PASS** | combo → 2 do-nothing minutes → breakpoint COMPLETE, `vid=None`; venue 100% |
| L-A4 | **PASS** | full cross both legs, both COMPLETE in one resolve, **zero venue trade** |
| L-A3 | **PASS** | cross exactly 0.02/0.32; **3 complete at mid** (FIFO gave m1 full cross + both sells); 1 residual combo; m2/m3 complete at bp |
| L-B2 | **PASS** (variant) | m1 100% filled by +1m → terminal sweep COMPLETEd it, no over-trade; m2 full trail. Cross variant superseded by B3 |
| L-B3 | **PASS** | true-up residual 0.0221/0.385 crossed at one mid; m1 COMPLETE mid-flight; **net flipped** to SELL 0.0379/0.575 (exact arithmetic) |
| L-B1 | **PASS** | cancel+replace → ONE combo, 2 contributors; per-leg **asymmetric fills** (BTC fast/ETH slow) paced correctly; INV1 held |
| carve-out | **PASS** (fired naturally in B1) | `protected=1`; standalone dur=60s; **never cancelled** (INV5); **1e-7 dust leg accepted by venue** |
| L-C1 | **PASS** (3-event recipe) | protect at boundary (`protected 1→2`); **cross=0 vs opposing flow** (INV8, unconditional freeze); standalone `Ntj5s` + opposite trail `pANtH` **coexisted** (anti-netting §7); also exercised the L-G2 shape (bp+intake+protect in one resolve) |
| L-H5 | **PASS** | 0 legacy submissions, 0 runner errors, 0 submit failures, heartbeats present; all WS errors attributable to the unregistered REST probe + pre-fix startup combos |

**Bug found & fixed during the session:** idle-engine re-resolves (one empty resolve/min after all
orders completed) — runner now re-arms the breakpoint only while orders are ACTIVE; verified 0
empty resolves post-fix.

**Testnet execution characteristics (recalibration knowledge):**
1. Tiny clips (≲0.02 BTC) fill **instantly** (venue `order_slices=1`) — staggered cases need
   ~0.06–0.1 BTC on the 300s key to retain residuals at +1m (probe: ~63% filled at +60s).
2. The venue TWAP **front-loads** (~1%/s at passiveness 0.04): an undisturbed trail finishes in
   ~100s regardless of duration. Residuals only survive to the protect boundary after a re-slice
   pins the order to the engine's linear pace → the C1 3-event recipe (T0 big order → +1m same-side
   order → +4m opposing order). Mainnet fill behavior will differ.
3. Venue accepts a **60s standalone duration** and the **1e-7 dust leg** (two open items closed);
   it marks a TWAP COMPLETE at duration end even if partially filled (dust leg drags `pct_filled`).
4. Additional observed gap: a PROTECTED order is never marked terminal inside the engine
   (`protected_orders` retains it; completion is venue-side only) — add to known gaps.

## SESSION 2/3 RESULTS (2026-07-02 afternoon, testnet, server zmq5)

| Case | Result | Evidence (server log RESOLVE lines) |
|---|---|---|
| L-E4 | **PASS** | `no mleg params for order_key=BTC_ETH_5T_TYPO` CRITICAL @14:43; order dropped, engine untouched |
| L-A7 | **PASS** | sub-lot order terminal at first resolve (14:45:05), **no combo placed** |
| L-A2 | **PASS** | ONE combo **BUY 0.02/SELL 0.32 exactly** (0.006+0.010+0.004); all 3 models completed together at +3m bp |
| L-A5 | **PASS** | S5 exact: BTC cross 0.008 (net 0), ETH cross 0.096, **naked ETH SELL 0.032 residual** owned by m1; m2 COMPLETE at mid with zero venue footprint (15:15:05) |
| L-A6 | **PASS** | two-horizons exact: combo 0.009/0.144 = 3min slice of (0.006/3+0.005/5 paces); at +3m bp m1 COMPLETE + **tail combo 0.002/0.032** re-paced to m2's true +5m end |
| L-G1 | **PASS** | sends at T0−1.5s/T0+1.5s: #1 acted at T0 (15:27:05), #2 buffered to +1m (15:28:05); deterministic windows |
| L-B4 | **PASS** | near-exact offset: cross 0.0367/0.587 wiped both orders in one resolve, **vid=None (no replacement combo)**; ±dust shortfall as tolerated |
| L-B5 | **PASS** | rolling consolidation: 3 placements, 2 cancel+replace re-slices (0.1→0.03505→0.018386), INV1 held, all complete by +5m, no drift |
| L-B6 | **PASS** | double flip: BUY 0.06 → cross 0.0233/0.353 flips trail to **SELL 0.0267/BUY 0.447** → cross 0.009/0.126 flips back to **BUY 0.001/SELL 0.034**; one combo per resolve throughout |
| L-C2 | **PASS** | `protected 2→4` in ONE resolve (15:58:05): both big orders carved into **their own** standalone combos (confirmed design b) while m3 completed at its bp |
| L-E3 | **PASS (venue tolerant)** | 10-decimal qty accepted end-to-end (combo placed + completed); no rejection to surface — the CRITICAL failure-logging path stands proven by the 9b unit smoke + the live 403 observed during the 9c spike |
| L-E1 | **PASS (approx)** | B4's ±dust remainder → shortfall handling observed; full S8 group-dust remains deterministic-only (grouping=A) |
| L-D2 | **PASS (evidence)** | re-slices shrink/track trued fills quantitatively (B5's 0.1→0.035→0.018 sequence; B1/B2/C1 early-completions with zero over-trade) |
| L-F1 | **PASS** | two engines resolved the SAME tick (16:06:05) independently: BTC-ETH combo + BTC-BNB combo (canonical legs: BNB sorted to LEG_A), separate protected state, no cross-pair netting |
| L-H5 | **PASS** | campaign-wide: 0 runner errors, 0 submit failures, 0 legacy submissions, 0 WS errors post-15:00; venue flat at end |

**Driver artifact (not an engine issue):** the first A5 attempt was spoiled by a test-driver
tick-race (two "same-window" sends straddled a tick); the engine handled the accidental straddle
correctly (extra G1 evidence). Driver fixed with a tick-race guard; A5 rerun passed.

### L-H1 RESULT (run 2026-07-02 16:30, operator-approved feed kill)

**FINDING — feed death produces STALE prices, not missing prices.** Killing
`websocket_data.py --mode live` leaves the SHM segment populated with the last book; `pn_bbo`
keeps returning it (probe: identical bid/ask, `row_timestamp` age climbing 22s → 60s+). The
`bbo unavailable` guard therefore does NOT trip (it only covers a missing/unreadable segment or
empty rows). Demonstrated concretely: a perfect-offset pair sent during the outage was **crossed
at a ~64-second-old mid** (`RESOLVE 16:31:05 cross={0.008, 0.128}`, both COMPLETE) — no skip, no
warning. INV4 still held (both sides got the SAME stale mid — internally fair), but the cross
price can deviate from the true market during an outage.

**Verdict: PASS as executed (engine behaved as coded; recovery clean after feed restart — SHM
fresh <1s).**

**Hardening IMPLEMENTED + verified live (2026-07-02 16:56, user-decided design):** `pn_bbo` now
emits a **CRITICAL `STALE BBO` alert** when the snapshot's `row_timestamp` age exceeds **60s**
(`PN_STALE_BBO_ALERT_S`, rate-limited to one alert per symbol per 30s). Resolves are **NOT
blocked** — they continue on the last book (per operator decision; the alert is the signal to
restart the feed). Verified: with the feed dead 4 minutes, the breakpoint resolve logged one
CRITICAL per leg symbol (`age 238s > 60s`) and completed the order normally; feed restart
restored fresh snapshots.

## FULL CATALOG STATUS ROLL-UP (all 31 cases, as of 2026-07-02)

- **Verified live (24):** A1 A2 A3 A4 A5 A6 A7 · B1 B2* B3 B4 B5 B6 · C1 C2 · D1 D2 · E1* E3* E4 ·
  F1 F2 · G1 G2 (*B2 = correct fully-filled variant; E1 = approx via B4; E3 = venue tolerant,
  logging path unit-proven).
- **Verified by observation/documentation (2):** G3 (sub-second bp offset — expected behavior),
  H5 (standing, clean across all sessions).
- **Deterministic-only by nature (2):** D3 (cancel-gap fills; S7 property), E2 (overshoot; S9 —
  standing live watch never fired, correctly).
- **Pending external hand (1):** H2 (needs a natural WS disconnect during a long run — passive watch).
- **Documented v1 gaps, by decision (3):** C3 (~0s standalone edge — 60s standalones proven fine),
  H3 (restart recovery), H4 (client cancels).

## Known-gap summary (accepted for v1, revisit later)
1. Client cancels don't reach the engine (L-H4).
2. No restart recovery (L-H3).
3. No submit-failure retry/recovery (L-E3).
4. Alpha gets SUCCESS even for dropped bad order_keys (L-E4).
5. ~0s standalone duration at exact-horizon-end carve-out (L-C3) — hardening decision pending
   observation.
6. FD pre-flight check still relaxed to `>= 10` in `base_checks.py` — restore `>= 50000` before
   production.

## RE-VERIFICATION (10x, user-approved)

Campaign: every live-verifiable case re-run one at a time at 10x quantities on a fresh server;
6-block evidence per case (narration / INV2 fill accounting / venue position delta / combined
multi-log dump / GET_ORDER_DETAILS payload+response / H5); the user manually approves each case
in chat before the next one starts. Harness: `retest_cases.py <CASE> --scale 10`.

**Bug found & fixed during evidence-tooling bring-up (2026-07-08):** GET_ORDER_DETAILS was
broken for pair-netting orders — (a) `detect_order_timeout` crashed (TypeError) once the
`place_order_info` Redis key expired (24 h TTL), returning FAILED; (b) nothing ever updated the
order-info store past the init record (OPEN, executed 0), and after ~2x grouping interval the
legacy "no parent assigned" branch would flip a correctly-executing order to ERROR. Fix:
`runner.py` now mirrors engine truth into the store every resolve via `update_get_order_info`
(live executed/vwap while OPEN incl. protected; CLOSED with final attribution at terminal) and
marks engine-managed orders in `CHILD_PARENT_EXITS`; `detect_order_timeout` gained a None-guard.
Verified live: terminal response avg prices match the venue's `average_executed_price`
digit-for-digit. 11/11 deterministic suites green with the change.

| Case | Date (UTC-ish local) | Scale | Verdict | Key numbers |
|------|----------------------|-------|---------|-------------|
| A1 | 2026-07-08 20:02-20:05 | 10x (0.1 BTC / 1.6 ETH) | **PASS (user-approved)** | one combo `JHPu9`; COMPLETE at bp, vid=None; INV2 diff +0.000000 both legs; venue delta BTC +0.1 / ETH -1.6 exact; get_order_detail terminal CLOSED/FILLED 0.1@62222.6231, 1.6@1737.1644 == venue avg px; H5 clean |
| A2 | 2026-07-08 20:29-20:32 | 10x (0.06+0.10+0.04 BTC) | **PASS (user-approved)** | ONE combo `341To` BUY 0.2 / SELL 3.2 = exact sum; all 3 COMPLETE together at bp; INV2 diff 0 all six legs; identical grouped VWAP 62243.19/1738.31 per model (Sec.8 pro-rata); venue delta BTC +0.2 / ETH -3.2 exact; get_order_detail 15s polls SUCCESS/OPEN in flight, CLOSED/FILLED terminal; H5 clean. Noted: store refresh is resolve-granular (quiet minutes -> no partial-fill updates mid-flight); m600003 executed shows ~1e-17 float artifact |
| A3 | 2026-07-08 21:41-21:44 | 5x* (3 BUY 0.05+0.10+0.05 vs 2 SELL 0.075+0.025 BTC) | **PASS (user-approved)** | INTAKE params logged for all 5; internal CROSS 0.1/1.6 at ONE mid 62106.45/1735.97, m1/m4/m5 COMPLETE zero-footprint; residual combo `v9XhX` BUY 0.1/SELL 1.6, m2+m3 COMPLETE at bp; INV2 diff 0 all 10 legs; FIFO cross alloc visible (m2 crossed-half OPEN, m3 all-market); venue delta BTC +0.1/ETH -1.6 exact (0.3 gross -> 0.1 venue); H5 clean. *scale reduced 10x->5x at user request mid-run |
| A4 | 2026-07-21 00:21 | 5x (BUY 0.04/0.64 vs SELL 0.04/0.64) | **PASS (user-approved)** | perfect offset: CROSS 0.04/0.64 at ONE mid 64710.55/1869.49, both COMPLETE in one resolve, vid=None (NO venue order); INV2 diff 0 all 4 legs 100% crossed 0 market; venue delta BTC 0/ETH 0 exact, ZERO venue combos, USDT unchanged 68142.64->68142.64 (zero fees); get_order_detail terminal CLOSED/FILLED with crossed_qty in raw_data; H5 clean |
| A5 | 2026-07-21 17:24-17:27 | 10x (BUY 0.08/1.28 vs SELL 0.08/0.96) | **PASS (user-approved)** | BTC fully crossed at mid (net 0); ETH crossed 0.96; NAKED ETH SELL 0.32 combo `I1FZE` with DUST BTC leg (1e-7, venue-confirmed in WS child payload); INV2 diff 0 all 4 legs; m1 ETH blend 0.96@1869.49 + 0.32@1925.34 -> vwap 1883.45; venue delta BTC 0 / ETH -0.32 exact; venue pct 50% = dust-leg display artifact (real legs 100%); H5 clean. **Finding at this gate:** combo filled in ~44s but engine completed at bp (~3min) -> user chose Option B: event-driven early completion via callback_order_completed |

**BEHAVIOR CHANGE (2026-07-21, from the A5 re-run onward):** early completion implemented --
`callback_order_completed` (WS thread) -> `runner.notify_venue_complete(vid)` queue -> engine
`sweep_venue_complete(vid)` on the grouping thread (<=0.1s): ingests the terminal combo's fills
once, retires the trail (no cancel), settles fully-filled orders immediately (EARLY-COMPLETE log
line), settles fully-filled PROTECTED owners (closes the "protected never terminal" gap for the
filled case), keeps partially-done orders ACTIVE with their residual waiting for the already-armed
breakpoint (TWAP pacing unchanged). Netting-neutral by construction (cross sizes on target-actual
residuals). Catalog expectations shift: fast-fill cases now read "COMPLETE on venue
order_completed (seconds)" instead of "COMPLETE at breakpoint". Locked by
tests/test_early_complete.py (EC1-EC7: weights/INV2, A6-shape no-double-count, B1/B2-shape
netting-neutrality vs baseline, legacy partial-fill path, protected-owner settle + INV5,
idempotency/races); 12/12 suites green.
| A5-rerun | 2026-07-21 21:20-21:21 | 10x (same as A5) | **PASS (user-approved)** | EARLY-COMPLETION live proof: cross + m2 COMPLETE at tick as before; naked ETH combo `zd6PU` filled at venue ~21:21:10 -> EARLY-COMPLETE + get_order_detail CLOSED same millisecond (21:21:10.793) vs 3-min bp wait before; INV2 diff 0 all legs (blend 0.96@1869.49+0.32@1922.30 -> 1882.69); venue delta BTC 0/ETH -0.32 exact; no bp cancel (trail retired by sweep); H5 clean; case wall-time ~80s vs ~3.5min |
| A6 (attempt 1) | 2026-07-21 21:28-21:34 | 10x (0.06/0.96 @180s + 0.05/0.80 @300s) | **FAIL -> root-caused (C3 edge, first live sighting)** | summed-rate combo 0.09/1.44 + EARLY-COMPLETE m1 + re-pace 0.02/0.32 all CORRECT; at m2's horizon end its combo was 90.5% filled -> cancel-replace tried a 0s-duration standalone -> venue 422 (min 0.5min) -> 0.061 ETH stranded (E3 delta CHECK, H5 submit failures 1). Fix decided by user: NEVER cancel protected quantity |

**BEHAVIOR CHANGE #2 (2026-07-21, from the A6 re-run onward): protect-time ADOPTION.** A combo
carrying newly-protected quantity is never cancelled: it is ADOPTED (kept running; venue TWAPs
extend past duration) and terminates via order_completed -> sweep. Active co-riders' re-pace
combos are sized NET of their still-open share in the adopted combo (live venue qty == sum of
residuals -- no double-fill); netting likewise crosses only UNCOVERED residual. Adopted fills are
delta-ingested and allocated FIFO, protected owners first. SHARED adoptions carry a backstop at
the co-riders' re-pace breakpoint: cancel + DONE_WITH_SHORTFALL + CRITICAL (PROTECTED_SHORTFALL)
if still short and no other live coverage. The classic standalone carve-out survives only as a
fallback for uncovered residual, duration clamped >= 30s (venue minimum) -- the 422 is
structurally impossible now. C1/C2 expectations change: protected orders keep their running
combo instead of receiving a fresh standalone. Locked by tests EC8-EC11 + reworked S6 suites
(engine/attribution); 12/12 suites green.
| A6 (re-run, fresh feed) | 2026-07-21 23:13-23:17 | 10x (same as attempt 1) | **PASS (user-approved) -- ADOPT live proof** | combo `UVW6a` 0.09/1.44; at m1 horizon end w/ residual: ADOPT (owners=m1, co_rider=m2, deadline=+2m) -- NO cancel/422; re-pace `7zTIf` sized net of adopted share; venue EXTENDED and finished UVW6a 18s later -> EARLY-COMPLETE m1 exact 0.06/0.96 (FIFO protected-first); 7zTIf finished -> m2 exact 0.05/0.80; both venue combos COMPLETE 100% (attempt 1: CANCELED 90.5%); INV2 diff 0 all legs; delta BTC +0.11/ETH -1.76 exact; backstop armed, never needed; H5 clean; no STALE alerts (feed restarted after ~2-day stall found via the STALE-BBO alert -- A4/A5 crosses had been marked at frozen mid 64710.55, venue/positions unaffected) |
| A4 (re-run, fresh feed) | 2026-07-21 23:40 | 5x | **PASS (user-approved)** | CROSS 0.04/0.64 at LIVE mid 66413.05/1922.90 (supersedes stale-mid 64710.55 marks); both COMPLETE one resolve, vid=None, zero venue orders, USDT unchanged to the cent; deltas 0/0; H5 clean |
| A5 (re-run, fresh feed) | 2026-07-21 23:41 | 10x | **PASS (user-approved)** | BTC crossed at live 66413.05 (net 0); ETH 0.96@1923.18 + naked SELL 0.32 combo `1vIKo` (dust BTC leg); EARLY-COMPLETE ~51s; blend cross 1923.18 + market 1922.45 (0.04% apart -- stale-era 3% gap gone); INV2 diff 0 all legs; delta BTC 0/ETH -0.32 exact; H5 clean |
| A7 | 2026-07-21 23:46 | unscaled by design (0.0003/0.003) | **PASS (user-approved)** | terminal at FIRST resolve as DONE_WITH_SHORTFALL (both legs sub-lot: ~$20/$5.8 vs venue mins $50/$20); NO combo placed, zero venue footprint, USDT unchanged; get_order_detail CLOSED + state declared in raw_data. Fixes from this gate: exec_type now CLOSED (not FILLED) for shortfall states; harness labels declared shortfalls SHORTFALL-AS-DECLARED instead of false FAIL |
| B1 | 2026-07-21 23:52-23:57 | 10x (1.0/16 + 0.2/3.2 same-side +1m) | **PASS (user-approved)** | real TWAP pacing at size (0.6/10.132 partial @ 1min); consolidation cancel XgamE@61.7% -> ONE combo dV2vI 0.5/7.601 EXACT combined-rate math off live true-up; EARLY-COMPLETE m2 (0.2/3.2); m1 PROTECTED at final min -> fallback standalone 66ca3 (60s) -> venue-completed -> m1 exact 1.0/16 (blend vwap 66485.72); INV2 diff 0 all legs; delta BTC +1.2 exact / ETH -19.2 vs -19.201 (venue granularity) after harness fix (window-fetch now counts standalone vids -- was undercounting); H5 clean; idempotent duplicate order_completed observed + no-opped |
| B2 | 2026-07-22 00:19-00:22 | 10x (BUY 1.0/16 + SELL 0.2/3.2 @ +1m) | **PASS (user-approved)** | cross vs partially-filled residual at LIVE mid 66591.85/1938.34 (0.016% from market fills); m2 COMPLETE zero-footprint; residual combo iXBrg 0.1712/2.668 = exact target-actual off live fills; EARLY-COMPLETE; m1 DONE_WITH_SHORTFALL on 0.0001 BTC venue-lot dust (Sec.9 as designed, within min_lot); E3 window-fetch: BTC +0.7999/ETH -12.8 exact; E5 shows exec_type=CLOSED for shortfall (A7 fix live); H5 clean. Cosmetic: protected=1 carryover count from B1's completed standalone (lifetime list, display only) |
| B3 (attempt 1) | 2026-07-22 00:31-00:35 | 10x (BUY 0.6/9.6 + SELL 0.6/9.6 @ +1m) | **flip PASS / accounting FAIL -> root-caused (D3 cancel-gap, first live sighting)** | cross 0.0244/1.921 at live mid + net FLIP to SELL combo 0.5756/7.679 all exact; BUT 0.317 ETH filled between the pre-cancel fills read and the venue-side halt -> engine books said 9.6 sold, venue sold 9.917 (E3: ETH -0.317 unaccounted). Fix decided by user: cancel-confirm-before-replace |

**BEHAVIOR CHANGE #3 (2026-07-22, from the B3 re-run onward): cancel-confirm-before-replace.**
The trail's single authoritative fills read moves to AFTER the venue confirms the cancel
(order_canceled/completed -> ORDERS_DICT terminal): POST cancel -> HOLD (resolve defers; runner
retries ~0.1s; nothing crossed/placed on unconfirmed numbers) -> venue-confirmed FINAL read
(includes any cancel-race fills) -> settle/net/place off final numbers. User decision: hold
until confirmed (no proceed-anyway timeout); CANCEL_CONFIRM_OVERDUE CRITICAL + cancel re-POST
every 10s while held. Backstop cancels of adopted combos wait the same way; an adopted combo
dying with unfilled shares triggers RECOVERY fallback standalones for any protected owner whose
coverage evaporated (closes a second stranding path found in test design). Classification is now
time-only pre-confirm; market-completed orders settle on final fills. Locked by EC12-EC15
(race-gap sizing, deferral idempotency, overdue alert/re-POST, backstop wait + recovery);
12/12 suites green.
| B3 (re-run, cancel-confirm) | 2026-07-22 16:44-16:48 | 10x (same as attempt 1) | **PASS (user-approved) -- cancel-gap eliminated** | venue streamed fills up to 16:46:04; cancel POST at tick; order_canceled confirm 16:46:05.474 BEAT the first is_terminal check (no deferral needed); FINAL read m1 0.5282/8.305 -> CROSS 0.0718/1.295 off true residual -> flip SELL 05AQX 0.5282/8.305 exact; EARLY-COMPLETE m2 0.6/9.6; INV2 diff 0 all 8 legs; E3 BTC 0/0 ETH 0/0 EXACT (attempt 1: -0.317 unaccounted); venue flows offset symmetrically; H5 clean |
| B4 | 2026-07-22 17:02-17:05 | 10x (BUY 1.0/16 + SELL 0.37/5.9 @ +1m) | **PASS (user-approved) -- HOLD path live-proven** | first live deferral: HOLD at 17:03:05 tick, resolve completed on venue-confirmed numbers (B3 proved confirm-wins-race; B4 proves genuine hold) ; m1 ~40% filled at cross (slower pace than the 1x recipe's ~60% -> "wipe both/vid=None" expectation shifted to correct HC4 outcome): cross 0.37/5.9 wiped m2 (COMPLETE zero-footprint), residual combo z5rSR 0.2287/3.701 exact; EARLY-COMPLETE -> m1 DONE_WITH_SHORTFALL on 0.001 ETH venue-lot dust; INV2 all PASS; E3 BTC +0.63 exact / ETH -10.099 vs -10.1 (dust); H5 clean |
| B5 | 2026-07-22 17:25-17:30 | 10x (1.0/16 + 0.1/1.6 @+1m + 0.1/1.6 @+2m) | **PASS (user-approved)** | two confirmed cancel-replace re-slices (CqlKK@61.7% -> 5zvuG 0.3751/6.40075 -> HOLD -> ztERw 0.181443/2.134062, combined-rate exact each time); INV1 one trail at any instant; EARLY-COMPLETE m2; at 17:29:05 m1+m3 both protected with trail already venue-retired -> TWO fallback standalones in one resolve (organic C2 shape) -> both venue-completed; all 3 orders DONE_WITH_SHORTFALL on venue-lot dust (max 0.00064 ETH); INV2 all 6 legs PASS; E3 BTC +1.1999/+1.2, ETH -19.199/-19.2 across FIVE venue combos (~$160k gross); 2nd live HOLD; H5 clean |
| B6 | 2026-07-22 17:45-17:50 | 10x (BUY 0.6/9.6 + SELL 0.5/8.0 @+1m + BUY 0.1/1.6 @+2m) | **PASS (user-approved)** | flip-flop on confirmed numbers: HOLD->flip SELL DebI5 0.4999/6.069 (m1 COMPLETE via 0.0001 BTC + 1.931 ETH cross); HOLD->flip-back (BTC cross 0.1, ETH cross 0 -- m2's ETH leg already 100% filled) -> 3QwGl SELL/SELL both legs (per-leg HC3 independence live); first MULTI-OWNER ADOPT (3QwGl owners=[m2,m3]); m2 settled on final fills; m3 via fallback standalone qPFtG; INV2 all PASS (dust shortfalls only); E3 BTC +0.2001/+0.2, ETH -3.199/-3.2; 2 HOLDs; H5 clean. Cosmetic noted: ATTRIB line omits protected component breakdown (in total/vwap only) |
| C1 | 2026-07-22 18:09-18:15 | 10x (1.0/16 + re-slicer 0.1/1.6 @+1m + OPPOSING 0.6/9.6 @+4m) | **PASS (user-approved)** | Sec.7 full semantics under all 3 behavior changes: G2 composition (bp+intake+protect one resolve at 18:13:05); trail already venue-retired at protect -> fallback standalone emjJp (B6 covered the adoption carry; both Sec.7 mechanisms now live); FREEZE HELD: 0 CROSS lines despite opposing arrival vs 0.09/1.47 protected residual; anti-netting: emjJp (buy) + zK2Xq (sell 0.6/9.6 FULL size) opposite directions concurrently; INV5 never cancelled; INV2 all PASS (m2 exact, m1/m3 venue-lot dust -> DONE_WITH_SHORTFALL correctly, user-reviewed: lot-truncation crumbs 0.0001/0.001 grid); E3 BTC +0.4999/+0.5, ETH -7.999/-8; H5 clean |
| C2 | 2026-07-22 18:39-18:44 | 10x (0.6/9.6 + 0.4/6.4 @T0, re-slicer 0.1/1.6 @+1m) | **PASS (user-approved)** | grouped combo rJsqk 1.0/16; HOLD->confirm re-slice M1OaD 0.448225/6.39325; EARLY-COMPLETE m3; at 18:43:05 BOTH bigs protected in ONE resolve (protected +2) -> own standalones sS1yd + PtxEV (combo already venue-retired -> fallback path) -> both venue-completed; INV2 all 6 legs PASS (lot dust); E3 BTC +1.0999/+1.1, ETH -17.599/-17.6; H5 clean. NOTE (user-caught): harness recipe uses a same-side +1m re-slicer for m3, NOT the catalog's opposing SHORT @+2m -- core property (double-protect one resolve) verified; the pro-rata-cross-vs-two-actives variant (C2b) offered and declined; key names 5T_SHORT/LONG are param-set names, not sides |
| E3 | 2026-07-22 19:28-19:30 | 10x (BUY 0.123456789 BTC / 1.6 ETH) | **PASS (user-approved)** | 9-dp qty traced end-to-end: intake verbatim -> engine 0.12345679 -> venue ACCEPTED (no reject) -> executed 0.1234 on the 0.0001 lot grid (99.977%) -> DONE_WITH_SHORTFALL with declared crumb 0.00005679 (~$3.7) within min_lot; ETH exact 1.6; EARLY-COMPLETE ~2min; E3 delta == venue digit-for-digit; H5 clean. Cosmetic: combo id prefix uses the pair's first-seen order_key (5T_SHORT) -- documented v1 representative-key behavior |
| E4 | 2026-07-22 19:35 | qty irrelevant (BTC_ETH_5T_TYPO key) | **PASS (user-approved) + 2 fixes** | CRITICAL 'no mleg params' 14ms after intake; order dropped; NO engine order, NO combo, zero venue footprint, USDT unchanged; H5 clean. EVIDENCE-5 probe caught: (a) get_order_detail KeyError crash on present-but-UNKNOWN order_key (guard added in detect_order_timeout -- sibling of the A1-gate fix); (b) dropped intakes sat OPEN forever in the store -> runner now pushes ERROR/REJECTED (state=REJECTED_AT_INTAKE) closing the client-visibility half of known-gap #4 (placement-ack SUCCESS half stays documented) |
| F1 | 2026-07-22 19:41-19:44 | 10x (BTC/ETH 0.08/1.28 + BTC/BNB 0.08/8.0 same window) | **PASS (user-approved)** | two engines, same tick, two independent combos; canonical mapping live (BNB sorts to LEG_A: combo = SELL 8.0 BNB / BUY 0.08 BTC); NO cross-pair netting (each combo carries its own 0.08 BTC); ETH pair EARLY-COMPLETE exact; BNB pair: horizon-end resolve preceded venue completion -> ADOPT bridged it -> COMPLETE exact 8.0/0.08 (pre-A6-rule this was the 422 path); E3 exact zero diff on ALL THREE symbols; both combos 100%; H5 clean |
