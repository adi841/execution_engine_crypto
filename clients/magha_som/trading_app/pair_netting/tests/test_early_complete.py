"""Early-completion sweep verification (venue ``order_completed`` -> engine settles NOW).

User decision at the live A5 approval gate (2026-07-21): a combo that the venue finishes in
seconds must COMPLETE its client orders immediately (event-driven via
ws_order_handler.callback_order_completed -> runner queue -> engine.sweep_venue_complete), not
at the horizon breakpoint. These tests lock the sweep's contracts:

  * EC1  trail fully fills -> sweep -> all contributors COMPLETE; fills split by weights (INV2).
  * EC2  partial-slice trail (A6-shape, 180s+300s) -> short order COMPLETE, long stays ACTIVE,
         fills ingested EXACTLY ONCE (double-count regression), residual re-placed at the
         already-armed breakpoint with correct qty.
  * EC3  B1-shape: early-complete T0 order, then same-side arrival -> consolidated combo is the
         new order alone; identical to the no-sweep baseline.
  * EC4  B2-shape: early-complete T0 order, then OPPOSING arrival -> cross qty 0
         (netting-neutrality: a done order nets nothing) -- identical to baseline.
  * EC5  opposing arrival vs a PARTIALLY-filled active (no sweep) -> legacy path unchanged.
  * EC6  standalone protected combo completes -> owner terminal (fixes the "protected never
         terminal" gap for the filled case); INV5: never cancelled.
  * EC7  idempotency/races: unknown vid -> None; duplicate sweep -> no-op; sweep then resolve
         -> single ingestion.
"""

import datetime as dt

from _util import approx, check, banner, ok  # noqa: E402

from clients.magha_som.trading_app.pair_netting.domain import (  # noqa: E402
    LegId, LegTarget, Order, OrderState,
)
from clients.magha_som.trading_app.pair_netting.config import EngineConfig  # noqa: E402
from clients.magha_som.trading_app.pair_netting.engine import PairNettingEngine  # noqa: E402
from clients.magha_som.trading_app.pair_netting import fakes  # noqa: E402
from utils.zmq_server_schema import SideEnum  # noqa: E402

BUY, SELL = SideEnum.BUY, SideEnum.SELL
A, B = LegId.LEG_A, LegId.LEG_B
T0 = dt.datetime(2026, 1, 1, 12, 0, 5)
MID_A, MID_B = 50000.0, 3000.0


def _mins(t0, m):
    return t0 + dt.timedelta(minutes=m)


def _secs(t0, s):
    return t0 + dt.timedelta(seconds=s)


def _engine(legs):
    venue, md, fills, clk, alert = (fakes.FakeVenue(), fakes.FakeMarketData(),
                                    fakes.FakeFills(), fakes.FakeClock(T0), fakes.FakeAlert())
    md.set(A, MID_A - 1, MID_A + 1)
    md.set(B, MID_B - 1, MID_B + 1)
    cfg = EngineConfig(min_lot={A: 0.001, B: 0.001}, legs=legs)
    return PairNettingEngine(cfg, venue, md, fills, clk, alert), venue, md, fills


def _o2(oid, seq, start, horizon_s, side_a, qty_a, side_b, qty_b):
    legs = {A: LegTarget(side=side_a, qty=qty_a), B: LegTarget(side=side_b, qty=qty_b)}
    return Order(order_id=oid, arrival_seq=seq, arrival_ts=start, start_ts=start, horizon_s=horizon_s, legs=legs)


def _o1(oid, seq, start, horizon_s, side, qty):
    legs = {A: LegTarget(side=side, qty=qty)}
    return Order(order_id=oid, arrival_seq=seq, arrival_ts=start, start_ts=start, horizon_s=horizon_s, legs=legs)


# --------------------------------------------------------------------------- #
def test_ec1_full_fill_sweep_completes_all():
    banner("EC1 trail fully fills -> sweep -> contributors COMPLETE (weights + INV2)")
    eng, venue, md, fills = _engine(legs=(A, B))
    o1 = _o2("o1", 1, T0, 180, BUY, 0.06, SELL, 0.96)
    o2 = _o2("o2", 2, T0, 180, BUY, 0.10, SELL, 1.60)
    eng.intake(o1); eng.intake(o2)
    s = eng.resolve(T0)
    vid = s.trail_vid
    check(vid is not None and approx(s.trail[A]["qty"], 0.16), "one combo BUY 0.16")

    # Venue finishes the combo 40s in.
    fills.set(vid, A, 0.16, MID_A)
    fills.set(vid, B, 2.56, MID_B)
    done = eng.sweep_venue_complete(vid, _secs(T0, 40))
    check(done is not None and set(done) == {"o1", "o2"}, f"sweep completed both, got {done}")
    check(o1.state == OrderState.COMPLETE and o2.state == OrderState.COMPLETE, "states COMPLETE")
    check(not eng.trail.is_working, "trail retired by the sweep")
    check(vid not in venue.cancels, "nothing cancelled (combo already terminal at venue)")
    # INV2 per order: total == target on both legs; weights split 0.06/0.10.
    f1, f2 = eng.attribution("o1"), eng.attribution("o2")
    check(approx(f1[A].total_qty, 0.06) and approx(f2[A].total_qty, 0.10), "leg A split by weights")
    check(approx(f1[B].total_qty, 0.96) and approx(f2[B].total_qty, 1.60), "leg B split by weights")
    check(approx(f1[A].vwap, MID_A) and approx(f2[B].vwap, MID_B), "vwap = trail avg")
    ok()


def test_ec2_partial_slice_no_double_count():
    banner("EC2 partial-slice trail (A6-shape): short COMPLETEs, long waits; fills ingested ONCE")
    eng, venue, md, fills = _engine(legs=(A,))
    o1 = _o1("o1", 1, T0, 180, BUY, 3.0)         # 3 over 3min  -> 1.0/min
    o2 = _o1("o2", 2, T0, 300, BUY, 5.0)         # 5 over 5min  -> 1.0/min
    eng.intake(o1); eng.intake(o2)
    s = eng.resolve(T0)
    vid = s.trail_vid
    # breakpoint = o1 horizon end (+3m); slice = 2.0/min * 3min = 6.0 -> o1 full 3 + o2 partial 3.
    check(approx(s.trail[A]["qty"], 6.0), f"slice 6.0, got {s.trail[A]['qty']}")
    bp = s.breakpoint
    check(bp == _mins(T0, 3), "breakpoint at o1 horizon end")

    # Venue finishes the whole slice at +60s.
    fills.set(vid, A, 6.0, MID_A + 2)
    done = eng.sweep_venue_complete(vid, _secs(T0, 60))
    check(set(done) == {"o1"}, f"only the short order completes, got {done}")
    check(o1.state == OrderState.COMPLETE, "o1 COMPLETE")
    check("o2" in eng.active_orders, "o2 still ACTIVE (residual waits for its breakpoint)")
    check(approx(o2.legs[A].filled_qty, 3.0), f"o2 ingested its 3.0 share once, got {o2.legs[A].filled_qty}")
    check(approx(o2.residual_on(A), 2.0), "o2 residual 2.0")

    # Breakpoint resolve: must NOT re-ingest vid's fills (double-count regression) and must
    # re-place exactly the 2.0 residual.
    s2 = eng.resolve(bp)
    check(approx(o2.legs[A].filled_qty, 3.0), f"no double-count at bp resolve, got {o2.legs[A].filled_qty}")
    check(approx(s2.trail[A]["qty"], 2.0), f"residual re-placed 2.0, got {s2.trail[A]['qty']}")
    check(vid not in venue.cancels, "retired vid never cancelled")
    ok()


def test_ec3_b1_shape_same_side_after_early_complete():
    banner("EC3 B1-shape: early-complete T0 order, same-side arrival -> new order works alone")
    def run(sweep: bool):
        eng, venue, md, fills = _engine(legs=(A,))
        o1 = _o1("o1", 1, T0, 180, BUY, 3.0)
        eng.intake(o1)
        s = eng.resolve(T0)
        fills.set(s.trail_vid, A, 3.0, MID_A)             # fully filled fast
        if sweep:
            done = eng.sweep_venue_complete(s.trail_vid, _secs(T0, 40))
            check(set(done) == {"o1"}, "o1 early-completed")
        o2 = _o1("o2", 2, _mins(T0, 1), 180, BUY, 2.0)
        eng.intake(o2)
        s2 = eng.resolve(_mins(T0, 1))
        return s2, eng
    s_sweep, eng_a = run(sweep=True)
    s_base, eng_b = run(sweep=False)                       # baseline: fills read at the resolve
    for s2, eng in ((s_sweep, eng_a), (s_base, eng_b)):
        check(approx(s2.trail[A]["qty"], 2.0), f"trail = new order alone (2.0), got {s2.trail[A]['qty']}")
        check(s2.trail[A]["contributing"] == ["o2"], "only o2 contributes")
        check(eng.completed["o1"].state == OrderState.COMPLETE, "o1 terminal either way")
    check(approx(s_sweep.trail[A]["qty"], s_base.trail[A]["qty"]), "identical to baseline")
    ok()


def test_ec4_b2_shape_opposing_after_early_complete_nets_nothing():
    banner("EC4 B2-shape: opposing arrival after early completion -> cross 0 (netting-neutral)")
    def run(sweep: bool):
        eng, venue, md, fills = _engine(legs=(A, B))
        o1 = _o2("o1", 1, T0, 180, BUY, 1.0, SELL, 16.0)
        eng.intake(o1)
        s = eng.resolve(T0)
        fills.set(s.trail_vid, A, 1.0, MID_A)
        fills.set(s.trail_vid, B, 16.0, MID_B)
        if sweep:
            done = eng.sweep_venue_complete(s.trail_vid, _secs(T0, 40))
            check(set(done) == {"o1"}, "o1 early-completed")
        o2 = _o2("o2", 2, _mins(T0, 1), 180, SELL, 0.4, BUY, 6.4)
        eng.intake(o2)
        s2 = eng.resolve(_mins(T0, 1))
        return s2
    s_sweep = run(sweep=True)
    s_base = run(sweep=False)
    for s2 in (s_sweep, s_base):
        check(approx(s2.cross_qty[A], 0.0) and approx(s2.cross_qty[B], 0.0),
              f"cross 0 (done order nets nothing), got {s2.cross_qty}")
        check(s2.trail[A]["side"] == SELL and approx(s2.trail[A]["qty"], 0.4),
              "opposing order works alone SELL 0.4")
    ok()


def test_ec5_partial_fill_no_sweep_unchanged():
    banner("EC5 opposing arrival vs partially-filled active (no sweep) -> legacy path intact")
    eng, venue, md, fills = _engine(legs=(A,))
    o1 = _o1("o1", 1, T0, 180, BUY, 3.0)
    eng.intake(o1)
    s = eng.resolve(T0)
    fills.set(s.trail_vid, A, 1.0, MID_A)                 # partial only; venue NOT complete
    o2 = _o1("o2", 2, _mins(T0, 1), 180, SELL, 1.0)
    eng.intake(o2)
    s2 = eng.resolve(_mins(T0, 1))
    check(approx(o1.legs[A].filled_qty, 1.0), "true-up at resolve as before")
    check(approx(s2.cross_qty[A], 1.0), f"cross 1.0 vs the live residual, got {s2.cross_qty[A]}")
    check(o2.state == OrderState.COMPLETE, "opposing fully crossed -> COMPLETE")
    check(s2.trail[A]["side"] == BUY and approx(s2.trail[A]["qty"], 1.0),
          f"o1 residual 1.0 re-placed, got {s2.trail[A]}")
    ok()


def test_ec6_standalone_complete_settles_protected_owner():
    banner("EC6 standalone protected combo completes -> owner terminal; INV5 never cancelled")
    eng, venue, md, fills = _engine(legs=(A,))
    # Order with 30s left -> protect threshold (<=1 min) -> carved out on first resolve.
    o1 = _o1("o1", 1, T0, 30, BUY, 2.0)
    eng.intake(o1)
    eng.resolve(T0)
    check("o1" in eng.protected_orders and len(eng.protected) == 1, "carved out to standalone")
    spo = eng.protected[0]

    # Standalone fully fills at the venue.
    fills.set(spo.venue_order_id, A, 2.0, MID_A + 3)
    done = eng.sweep_venue_complete(spo.venue_order_id, _secs(T0, 20))
    check(set(done) == {"o1"}, f"protected owner settled, got {done}")
    check("o1" in eng.completed and "o1" not in eng.protected_orders, "moved to completed")
    check(eng.completed["o1"].state == OrderState.COMPLETE, "state COMPLETE")
    f = eng.attribution("o1")
    check(approx(f[A].total_qty, 2.0) and approx(f[A].vwap, MID_A + 3), "priced on standalone fills")
    check(spo.venue_order_id not in venue.cancels, "INV5: standalone never cancelled")
    ok()


def test_ec7_idempotency_and_races():
    banner("EC7 unknown vid -> None; duplicate sweep no-op; sweep-then-resolve single ingestion")
    eng, venue, md, fills = _engine(legs=(A,))
    o1 = _o1("o1", 1, T0, 180, BUY, 3.0)
    eng.intake(o1)
    s = eng.resolve(T0)
    vid = s.trail_vid

    check(eng.sweep_venue_complete("LEGACY_COMBO_xyz", _secs(T0, 10)) is None, "unknown vid -> None")

    fills.set(vid, A, 3.0, MID_A)
    done1 = eng.sweep_venue_complete(vid, _secs(T0, 40))
    check(set(done1) == {"o1"}, "first sweep completes")
    done2 = eng.sweep_venue_complete(vid, _secs(T0, 41))   # duplicate WS delivery
    check(done2 is None, f"duplicate sweep is a no-op (vid retired), got {done2}")
    check(approx(eng.completed["o1"].legs[A].filled_qty, 3.0), "fills ingested exactly once")

    # A later (empty) resolve must not resurrect or re-ingest anything.
    s2 = eng.resolve(_mins(T0, 1))
    check(approx(eng.completed["o1"].legs[A].filled_qty, 3.0), "still exactly once after resolve")
    check(s2.trail_vid is None and not s2.active_ids, "engine flat")
    ok()


# --------------------------------------------------------------------------- #
# EC8+ -- protect-time ADOPTION (A6-gate rule: never cancel protected quantity)
# --------------------------------------------------------------------------- #
def test_ec8_unshared_adopt_a6_shape():
    banner("EC8 unshared adopt (A6 shape): horizon-end with residual -> NO cancel, venue finishes")
    eng, venue, md, fills = _engine(legs=(A,))
    o1 = _o1("o1", 1, T0, 180, BUY, 3.0)
    o2 = _o1("o2", 2, T0, 300, BUY, 5.0)
    eng.intake(o1); eng.intake(o2)
    s = eng.resolve(T0)
    vid1 = s.trail_vid
    fills.set(vid1, A, 6.0, MID_A)                          # slice (3 + 3) fully fills early
    eng.sweep_venue_complete(vid1, _secs(T0, 60))           # o1 COMPLETE, o2 at 3.0
    s2 = eng.resolve(_mins(T0, 3))                          # bp: place o2 residual 2.0
    vid2 = s2.trail_vid
    check(approx(venue.leg_qty(vid2, A), 2.0), "residual combo 2.0")

    # Venue fills only 1.2 of 2.0 by o2's horizon end (+5m) -> the A6 failure moment.
    fills.set(vid2, A, 1.2, MID_A + 4)
    n_submits = len(venue.submits)
    s3 = eng.resolve(_mins(T0, 5))
    check(vid2 not in venue.cancels, "combo NOT cancelled at protect-time (adopted)")
    check(len(venue.submits) == n_submits, "and NO new venue order submitted (no 0s standalone)")
    check(s3.newly_adopted == [vid2] and s3.adopted_vids == [vid2], "snapshot reports adoption")
    check(eng.adopted[0].deadline is None, "unshared adoption -> no backstop deadline (venue extends)")
    check("o2" in eng.protected_orders, "o2 PROTECTED, owned by the adopted combo")
    check(approx(o2.legs[A].filled_qty, 4.2), f"true-up before adopt: 3.0+1.2, got {o2.legs[A].filled_qty}")

    # Venue extends and finishes -> order_completed -> sweep settles the owner.
    fills.set(vid2, A, 2.0, MID_A + 4)
    done = eng.sweep_venue_complete(vid2, _mins(T0, 6))
    check(set(done) == {"o2"}, f"adopted owner settled by the venue event, got {done}")
    check(eng.completed["o2"].state == OrderState.COMPLETE, "o2 COMPLETE (no shortfall)")
    f = eng.attribution("o2")
    check(approx(f[A].total_qty, 5.0), "INV2: o2 total exactly 5.0")
    check(not eng.adopted, "adopted list drained")
    ok()


def test_ec9_shared_adopt_subtract_sizing_fifo():
    banner("EC9 shared adopt (eviction shape): subtract-sized re-pace + FIFO protected-first")
    eng, venue, md, fills = _engine(legs=(A,))
    o1 = _o1("o1", 1, T0, 300, BUY, 5.0)                    # 1.0/min, ends +5m
    o2 = _o1("o2", 2, T0, 420, BUY, 7.0)                    # 1.0/min, ends +7m
    eng.intake(o1); eng.intake(o2)
    s = eng.resolve(T0)
    vid1 = s.trail_vid
    check(approx(venue.leg_qty(vid1, A), 10.0), "slice 2/min * 5min = 10")

    fills.set(vid1, A, 8.0, MID_A)                          # 8 of 10 by o1's horizon end
    s2 = eng.resolve(_mins(T0, 5))
    # weights 0.5/0.5 -> o1 filled 4.0 (residual 1.0, PROTECTED), o2 filled 4.0 (residual 3.0).
    check(vid1 not in venue.cancels, "shared trail NOT cancelled -- adopted")
    check(s2.newly_adopted == [vid1], "adoption reported")
    ac = eng.adopted[0]
    check(ac.protected_owner_ids == ["o1"] and ac.fifo_order == ["o1", "o2"], "FIFO: protected first")
    check(approx(ac.shares[A]["o1"].open_qty, 1.0) and approx(ac.shares[A]["o2"].open_qty, 1.0),
          "open shares 1.0/1.0 (weights x unfilled 2.0)")
    check(ac.deadline == s2.breakpoint, "shared adoption -> backstop at the re-pace breakpoint")
    vid2 = s2.trail_vid
    check(approx(venue.leg_qty(vid2, A), 2.0),
          f"re-pace sized NET of adopted share: 3.0-1.0=2.0, got {venue.leg_qty(vid2, A)}")
    # Sizing identity: live venue qty == sum of residuals.
    live = 2.0 + 2.0                                        # adopted open + new combo
    check(approx(live, o1.residual_on(A) + o2.residual_on(A)), "identity: live == sum residuals")

    # Venue finishes the adopted combo -> delta 2.0 allocated FIFO: o1 first (1.0), then o2 (1.0).
    fills.set(vid1, A, 10.0, MID_A + 2)
    done = eng.sweep_venue_complete(vid1, _secs(_mins(T0, 5), 30))
    check(set(done) == {"o1"}, f"o1 made whole first (FIFO), got {done}")
    check(approx(eng.completed["o1"].legs[A].filled_qty, 5.0), "o1 exactly 5.0")
    check(approx(o2.legs[A].filled_qty, 5.0), "o2 got the second 1.0 (4.0+1.0)")
    check(approx(o2.residual_on(A), 2.0), "o2 residual 2.0 == its live re-pace combo")

    fills.set(vid2, A, 2.0, MID_A + 3)                      # re-pace combo finishes
    done2 = eng.sweep_venue_complete(vid2, _mins(T0, 6))
    check(set(done2) == {"o2"}, "o2 completes")
    check(approx(eng.attribution("o2")[A].total_qty, 7.0), "INV2: o2 total exactly 7.0")
    ok()


def test_ec10_backstop_shortfall_and_fallback_clamp():
    banner("EC10 backstop at deadline: cancel + DONE_WITH_SHORTFALL + CRITICAL; fallback clamp >=30s")
    eng, venue, md, fills = _engine(legs=(A,))
    alerts = eng.alerts
    o1 = _o1("o1", 1, T0, 300, BUY, 5.0)
    o2 = _o1("o2", 2, T0, 420, BUY, 7.0)
    eng.intake(o1); eng.intake(o2)
    s = eng.resolve(T0)
    vid1 = s.trail_vid
    fills.set(vid1, A, 8.0, MID_A)
    s2 = eng.resolve(_mins(T0, 5))                          # adopt vid1 (deadline +7m), re-pace vid2=2.0
    vid2 = s2.trail_vid

    # Adopted combo STALLS (no more fills). At the +7m backstop resolve:
    s3 = eng.resolve(_mins(T0, 7))
    check(s3.backstopped_vids == [vid1], "backstop fired at deadline")
    check(vid1 in venue.cancels, "adopted combo cancelled AT THE BACKSTOP (and only then)")
    check(eng.completed["o1"].state == OrderState.DONE_WITH_SHORTFALL, "o1 shortfall (1.0 unfilled)")
    check(any(p.get("type") == "PROTECTED_SHORTFALL" for p in alerts.alerts),
          "CRITICAL PROTECTED_SHORTFALL emitted")
    check("o1" in s3.newly_completed, "backstop settle flows through newly_completed (ATTRIB path)")
    # o2 also hit ITS horizon end at +7m with vid2 unfilled -> vid2 adopted in the SAME resolve
    # (carries only o2 now); the 1.0 formerly covered by vid1 is uncovered -> fallback carve-out
    # with the VENUE-MINIMUM duration (was the 422 bug).
    check(vid2 not in venue.cancels, "o2's combo adopted, not cancelled")
    spo = eng.protected[-1]
    check(spo.owner_order_id == "o2" and approx(spo.legs[A].qty, 1.0),
          f"fallback standalone for the UNCOVERED 1.0, got {spo.legs[A].qty if A in spo.legs else None}")
    check(venue.submit_for(spo.venue_order_id)["horizon_s"] == 30,
          f"duration clamped to venue minimum 30s, got {venue.submit_for(spo.venue_order_id)['horizon_s']}")

    # Everything eventually fills: vid2 (2.0) + standalone (1.0) -> o2 COMPLETE with 7.0.
    fills.set(vid2, A, 2.0, MID_A + 1)
    eng.sweep_venue_complete(vid2, _secs(_mins(T0, 7), 20))
    fills.set(spo.venue_order_id, A, 1.0, MID_A + 2)
    done = eng.sweep_venue_complete(spo.venue_order_id, _secs(_mins(T0, 7), 40))
    check(set(done) == {"o2"}, f"o2 settles once ALL its venue orders are done, got {done}")
    check(eng.completed["o2"].state == OrderState.COMPLETE, "o2 COMPLETE")
    check(approx(eng.attribution("o2")[A].total_qty, 7.0), "INV2: o2 exactly 7.0")
    ok()


def test_ec11_netting_uses_uncovered_residual():
    banner("EC11 opposing arrival vs co-rider: cross capped at the UNCOVERED residual")
    eng, venue, md, fills = _engine(legs=(A,))
    o1 = _o1("o1", 1, T0, 300, BUY, 5.0)                    # 1.0/min, ends +5m
    o2 = _o1("o2", 2, T0, 600, BUY, 10.0)                   # 1.0/min, ends +10m (stays ACTIVE at +6m)
    eng.intake(o1); eng.intake(o2)
    s = eng.resolve(T0)
    vid1 = s.trail_vid
    fills.set(vid1, A, 8.0, MID_A)                          # 8 of 10 by o1's horizon end
    s2 = eng.resolve(_mins(T0, 5))                          # adopt vid1 (o1 res 1.0, o2 share 1.0)
    vid2 = s2.trail_vid
    # o2: filled 4.0, residual 6.0, adopted share 1.0 -> uncovered 5.0 (== vid2 qty).
    check(approx(venue.leg_qty(vid2, A), 5.0), f"re-pace 6.0-1.0=5.0, got {venue.leg_qty(vid2, A)}")

    # +6m: opposing SELL 6.0 arrives. o2's crossable qty must be the UNCOVERED 5.0, NOT 6.0.
    o3 = _o1("o3", 3, _mins(T0, 6), 180, SELL, 6.0)
    eng.intake(o3)
    s3 = eng.resolve(_mins(T0, 6))
    check(approx(s3.cross_qty[A], 5.0), f"cross capped at uncovered 5.0 (not 6.0), got {s3.cross_qty[A]}")
    check(vid1 not in venue.cancels, "adopted combo untouched by the cross")
    check(vid2 in venue.cancels, "o2's own (purely active) trail cancel-replaced as usual")
    check(s3.trail[A]["side"] == SELL and approx(s3.trail[A]["qty"], 1.0),
          f"net flips to SELL 1.0 (o3 residual), got {s3.trail[A]}")
    check(approx(o2.legs[A].crossed_qty, 5.0), "o2 crossed exactly its uncovered qty")
    # o2's book now: filled 4.0 + crossed 5.0 + adopted share 1.0 pending == target 10.0 (identity).
    fills.set(vid1, A, 10.0, MID_A + 2)
    done = eng.sweep_venue_complete(vid1, _secs(_mins(T0, 6), 30))
    check("o1" in done and "o2" in done, f"FIFO delta makes BOTH whole (o1 +1.0, o2 +1.0), got {done}")
    check(approx(eng.attribution("o2")[A].total_qty, 10.0), "INV2: o2 exactly 10.0")
    ok()


# --------------------------------------------------------------------------- #
# EC12+ -- cancel-confirm-before-replace (behavior change #3, B3 gate)
# --------------------------------------------------------------------------- #
def test_ec12_cancel_race_gap_fills_included():
    banner("EC12 cancel race: gap fills land during cancel -> final read includes them (B3 shape)")
    eng, venue, md, fills = _engine(legs=(A,))
    o1 = _o1("o1", 1, T0, 300, BUY, 0.6)
    eng.intake(o1)
    s = eng.resolve(T0)
    vid1 = s.trail_vid
    fills.set(vid1, A, 0.35, MID_A)                          # what a pre-cancel read WOULD see
    # The venue keeps filling between the cancel POST and the halt: +0.05 (the B3 0.317-style gap).
    venue.on_cancel = lambda vid: fills.set(vid, A, 0.40, MID_A) if vid == vid1 else None

    # +1m: opposing SELL 0.6 arrives (B3 shape: cross + flip).
    o2 = _o1("o2", 2, _mins(T0, 1), 180, SELL, 0.6)
    eng.intake(o2)
    s2 = eng.resolve(_mins(T0, 1))
    # Final read = 0.40 filled -> o1 residual 0.20 -> cross 0.20 (NOT 0.25) -> flip SELL 0.40.
    check(approx(o1.legs[A].filled_qty, 0.40), f"gap fills ingested (0.40), got {o1.legs[A].filled_qty}")
    check(approx(s2.cross_qty[A], 0.20), f"cross sized off FINAL residual 0.20, got {s2.cross_qty[A]}")
    check(o1.state == OrderState.COMPLETE and approx(eng.attribution('o1')[A].total_qty, 0.6),
          "o1 COMPLETE at exactly 0.6 -- no unaccounted venue qty")
    check(s2.trail[A]["side"] == SELL and approx(s2.trail[A]["qty"], 0.40),
          f"flip combo = o2 residual 0.40 exact, got {s2.trail[A]}")
    # Identity: venue executed for o1 == 0.40 (trail) and books show 0.40 market + 0.20 crossed.
    ok()


def test_ec13_deferral_until_confirmed():
    banner("EC13 hold: unconfirmed cancel -> resolve DEFERS (nothing placed); confirm -> completes")
    eng, venue, md, fills = _engine(legs=(A,))
    o1 = _o1("o1", 1, T0, 300, BUY, 0.6)
    eng.intake(o1)
    s = eng.resolve(T0)
    vid1 = s.trail_vid
    fills.set(vid1, A, 0.35, MID_A)
    fills.set_terminal(vid1, False)                          # venue confirm NOT yet arrived

    o2 = _o1("o2", 2, _mins(T0, 1), 180, SELL, 0.6)
    eng.intake(o2)
    n_submits = len(venue.submits)
    s2 = eng.resolve(_mins(T0, 1))
    check(s2.deferred, "resolve deferred while cancel unconfirmed")
    check(vid1 in venue.cancels, "cancel POSTed")
    check(len(venue.submits) == n_submits, "NOTHING placed on unconfirmed fills")
    check(approx(o1.legs[A].filled_qty, 0.0), "no ingestion before confirmation")
    check(approx(o1.legs[A].crossed_qty, 0.0) and o2.state != OrderState.COMPLETE,
          "no cross before confirmation")

    # Retry (runner cadence) still unconfirmed -> still deferred, still idempotent.
    s3 = eng.resolve(_secs(_mins(T0, 1), 1))
    check(s3.deferred and len(venue.cancels) == 1, "held; cancel not re-POSTed before the 10s cadence")

    # Confirmation lands (with the final gap fills) -> the retry completes the resolve.
    fills.set(vid1, A, 0.40, MID_A)
    fills.set_terminal(vid1, True)
    s4 = eng.resolve(_secs(_mins(T0, 1), 2))
    check(not s4.deferred, "resolve completes after confirm")
    check(approx(o1.legs[A].filled_qty, 0.40), "final fills ingested exactly once")
    check(approx(s4.cross_qty[A], 0.20) and approx(s4.trail[A]["qty"], 0.40),
          "cross + flip sized off final numbers")
    ok()


def test_ec14_overdue_alert_and_repost():
    banner("EC14 hold >10s: CANCEL_CONFIRM_OVERDUE CRITICAL + cancel re-POST; still nothing placed")
    eng, venue, md, fills = _engine(legs=(A,))
    alerts = eng.alerts
    o1 = _o1("o1", 1, T0, 300, BUY, 0.6)
    eng.intake(o1)
    s = eng.resolve(T0)
    vid1 = s.trail_vid
    fills.set(vid1, A, 0.35, MID_A)
    fills.set_terminal(vid1, False)

    o2 = _o1("o2", 2, _mins(T0, 1), 180, SELL, 0.6)
    eng.intake(o2)
    eng.resolve(_mins(T0, 1))                                # cancel POSTed, held
    n_submits = len(venue.submits)
    s2 = eng.resolve(_secs(_mins(T0, 1), 11))                # 11s into the hold
    check(s2.deferred, "still held")
    check(any(p.get("type") == "CANCEL_CONFIRM_OVERDUE" for p in alerts.alerts),
          "CANCEL_CONFIRM_OVERDUE CRITICAL emitted")
    check(venue.cancels.count(vid1) == 2, f"cancel re-POSTed with the alert, got {venue.cancels.count(vid1)}")
    check(len(venue.submits) == n_submits, "still nothing placed")
    ok()


def test_ec15_backstop_waits_for_confirm():
    banner("EC15 backstop cancel waits for venue confirm before settling (no premature shortfall)")
    eng, venue, md, fills = _engine(legs=(A,))
    o1 = _o1("o1", 1, T0, 300, BUY, 5.0)
    o2 = _o1("o2", 2, T0, 420, BUY, 7.0)
    eng.intake(o1); eng.intake(o2)
    s = eng.resolve(T0)
    vid1 = s.trail_vid
    fills.set(vid1, A, 8.0, MID_A)
    s2 = eng.resolve(_mins(T0, 5))                           # adopt vid1 (deadline +7m)
    vid2 = s2.trail_vid
    fills.set_terminal(vid1, False)                          # backstop cancel will NOT confirm yet
    fills.set(vid2, A, 2.0, MID_A + 1)                       # re-pace combo fully fills

    s3 = eng.resolve(_mins(T0, 7))                           # deadline: backstop POSTs cancel
    check(vid1 in venue.cancels, "backstop cancel POSTed")
    check(s3.backstopped_vids == [] and "o1" in eng.protected_orders,
          "owner NOT settled before venue confirm")
    check(any(a.venue_order_id == vid1 for a in eng.adopted), "combo still held in adopted")

    # Venue confirms (with gap fills that made o1 whole during the cancel race!).
    fills.set(vid1, A, 9.0, MID_A)                           # +1.0 gap -> FIFO -> o1 whole
    fills.set_terminal(vid1, True)
    s4 = eng.resolve(_secs(_mins(T0, 7), 5))
    check(s4.backstopped_vids == [vid1], "backstop completes after confirm")
    check(eng.completed["o1"].state == OrderState.COMPLETE,
          "o1 COMPLETE -- the confirmed final read caught the race fills; no false shortfall")
    check(not any(p.get("type") == "PROTECTED_SHORTFALL" for p in eng.alerts.alerts),
          "no PROTECTED_SHORTFALL for a made-whole owner")

    # o2 (protected at +7m, its vid1 share died unfilled with the backstop) must NOT be stranded:
    # the recovery hook gives its uncovered 1.0 a fallback standalone (venue-min duration).
    rec = [spo for spo in eng.protected if spo.owner_order_id == "o2"]
    check(len(rec) == 1 and approx(rec[0].legs[A].qty, 1.0),
          f"recovery standalone for o2's uncovered 1.0, got {[ (s.owner_order_id, s.legs) for s in eng.protected ]}")
    check(venue.submit_for(rec[0].venue_order_id)["horizon_s"] == 30, "recovery duration = venue min 30s")
    fills.set(rec[0].venue_order_id, A, 1.0, MID_A + 2)
    done = eng.sweep_venue_complete(rec[0].venue_order_id, _secs(_mins(T0, 7), 40))
    check(set(done) == {"o2"} and eng.completed["o2"].state == OrderState.COMPLETE,
          "o2 completes via the recovery standalone")
    check(approx(eng.attribution("o2")[A].total_qty, 7.0), "INV2: o2 exactly 7.0")
    ok()


def main():
    test_ec1_full_fill_sweep_completes_all()
    test_ec2_partial_slice_no_double_count()
    test_ec3_b1_shape_same_side_after_early_complete()
    test_ec4_b2_shape_opposing_after_early_complete_nets_nothing()
    test_ec5_partial_fill_no_sweep_unchanged()
    test_ec6_standalone_complete_settles_protected_owner()
    test_ec7_idempotency_and_races()
    test_ec8_unshared_adopt_a6_shape()
    test_ec9_shared_adopt_subtract_sizing_fifo()
    test_ec10_backstop_shortfall_and_fallback_clamp()
    test_ec11_netting_uses_uncovered_residual()
    test_ec12_cancel_race_gap_fills_included()
    test_ec13_deferral_until_confirmed()
    test_ec14_overdue_alert_and_repost()
    test_ec15_backstop_waits_for_confirm()
    print("\nEarly completion + adoption + cancel-confirm: ALL CHECKS PASSED")


if __name__ == "__main__":
    main()
