"""PairNettingEngine -- the re-solve orchestration (SPEC Sec.6 steps 1-9).

Runs at every change-event (new-order window or horizon-end; SPEC Sec.8). All side-effects go
through the injected ports (venue / marketdata / fills / clock / alerts) so the engine is pure
control logic, exercisable with no live venue.

COMBO-NATIVE venue model: TreadFi is combo-only (every order is a 2-leg multi_order). net_leg
still nets each leg INDEPENDENTLY (HC3/INV6), but the two legs' residuals are placed as ONE combo
per resolve, and each carved-out protected order is ONE combo. A leg with no real residual is
carried as a tiny dust leg (the venue rejects zero-qty legs). Combo cancel is atomic for both legs
(strictly better than the spec's accepted <=400ms one-leg exposure, Sec.13.1).

The loop, faithful to Sec.6:
  1. INGEST     drain the :05 window into the live set.
  2. TRUE-UP    read the working combo trail's per-leg cumulative fills, split each leg pro-rata
                by scheduled participation, reconcile each order to ACTUAL (HC4).
  2b/7. TERMINAL  residual-based COMPLETE / DONE_WITH_SHORTFALL + a SEPARATE overshoot path
                (hardened per the Step 3 review -- NOT flag-only).
  3. CLASSIFY   final-minute orders (remaining <= 1 min) -> PROTECTED, else ACTIVE.
  4. CANCEL     cancel the working combo trail (HC5). Standalone PROTECTED combos NEVER cancelled.
  5. CARVE-OUT  each newly-PROTECTED order's remainder -> its OWN combo, excluded from netting.
  6. NET        per leg, independently, via net_leg.
  8. RE-PACE    place the net residual as ONE combo to the next breakpoint, sized so each leg's
                slice runs at the SUM of its contributors' per-order rates (S1); true wall-clock.
  9. SNAPSHOT   record mids / crossed qty / trail state for attribution.
"""

import datetime as dt
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

from utils.zmq_server_schema import SideEnum

from . import dust, pacing, scheduler
from .alerts import overshoot_payload
from .attribution import LegFill, order_fills
from .config import EngineConfig
from .domain import (
    AdoptedCombo,
    AdoptedShare,
    ConsolidatedTrail,
    Contribution,
    LegId,
    Order,
    OrderState,
    ProtectedLeg,
    ResidualSpec,
    StandaloneProtectedOrder,
    TrailLeg,
)
from .net_leg import EPS, net_leg

# Tiny qty for a combo leg that has no real residual (venue rejects zero-qty legs). Matches the
# existing grouping code's 0.0000001 trick; negligible position impact.
DUST_QTY = 1e-7
# TreadFi rejects durations under 0.5 min -- the carve-out fallback clamps to this so a ~0s
# remaining window can never produce a 422 (observed live at the A6 gate, 2026-07-21).
VENUE_MIN_DURATION_S = 30
# Cancel-confirm-before-replace (behavior change #3, B3 gate): while a cancel is unconfirmed the
# resolve HOLDS (defers); this is the overdue-alert + cancel re-POST cadence, NOT a proceed-anyway
# timeout (user decision: never size the replacement on unconfirmed fills).
CANCEL_CONFIRM_ALERT_S = 10


@dataclass
class ResolveSnapshot:
    """What a resolve did -- recorded for attribution and asserted by tests (SPEC Sec.6 step 9).

    ``trail`` is a per-leg VIEW of the single combo trail: {leg: {side, qty, vid, contributing}}
    or None per leg. Both legs share the same combo ``vid``.
    """

    now: dt.datetime
    breakpoint: dt.datetime
    mids: Dict[LegId, float] = field(default_factory=dict)
    cross_qty: Dict[LegId, float] = field(default_factory=dict)
    trail: Dict[LegId, Optional[dict]] = field(default_factory=dict)
    trail_vid: Optional[str] = None
    protected_vids: List[str] = field(default_factory=list)
    newly_completed: List[str] = field(default_factory=list)
    active_ids: List[str] = field(default_factory=list)
    adopted_vids: List[str] = field(default_factory=list)      # combos adopted at protect-time (live)
    newly_adopted: List[str] = field(default_factory=list)     # vids adopted THIS resolve
    backstopped_vids: List[str] = field(default_factory=list)  # adopted combos cancelled at deadline THIS resolve
    deferred: bool = False                                     # HOLD: cancel not yet venue-confirmed; retry


class PairNettingEngine:
    def __init__(self, cfg: EngineConfig, venue, marketdata, fills, clock, alerts) -> None:
        self.cfg = cfg
        self.venue = venue
        self.md = marketdata
        self.fills = fills
        self.clock = clock
        self.alerts = alerts

        self.active_orders: Dict[str, Order] = {}            # ACTIVE, worked via the combo trail
        self.protected_orders: Dict[str, Order] = {}         # PROTECTED, carved out (record/pricing)
        self.protected: List[StandaloneProtectedOrder] = []  # standalone combos (never cancelled)
        self.adopted: List[AdoptedCombo] = []                # protect-time adopted combos (never cancelled pre-deadline)
        self.completed: Dict[str, Order] = {}                # terminal (COMPLETE / DONE_WITH_SHORTFALL)

        self.trail = ConsolidatedTrail()                     # the single live combo trail for the pair
        # Per-leg [(order, weight)] recorded at placement -> splits the combo's per-leg fills.
        self._trail_attrib: Dict[LegId, List[Tuple[Order, float]]] = {leg: [] for leg in cfg.legs}
        self._intake: List[Order] = []
        self.snapshots: List[ResolveSnapshot] = []
        # Cancel-confirm hold state (behavior change #3): (vid, cancel_sent_ts) while the trail's
        # cancel awaits venue confirmation; the resolve defers until fills.is_terminal(vid).
        self._retiring: Optional[Tuple[str, dt.datetime]] = None
        self._retire_alert_ts: Optional[dt.datetime] = None

    # ------------------------------------------------------------------ #
    # Intake (the :05 accumulation window; scheduler drains it -- Step 6)
    # ------------------------------------------------------------------ #
    def intake(self, order: Order) -> None:
        self._intake.append(order)

    # ------------------------------------------------------------------ #
    # The re-solve (SPEC Sec.6)
    # ------------------------------------------------------------------ #
    def resolve(self, now: dt.datetime, next_window_ts: Optional[dt.datetime] = None) -> ResolveSnapshot:
        # 1. INGEST -------------------------------------------------------
        for o in self._intake:
            self.active_orders[o.order_id] = o
        self._intake = []

        # 2. TRUE-UP standalones + adopted combos (HC4). The TRAIL's single authoritative read
        #    now happens AFTER cancel-confirm (behavior change #3, B3 gate) or at adoption --
        #    never on a still-working order whose fills can advance during the cancel race.
        self._true_up(now)

        # 2b. BACKSTOP overdue adopted combos (user rule, A6 gate): past their deadline they are
        #     cancelled and -- once the venue CONFIRMS -- final-ingested + settled (shortfall +
        #     CRITICAL if short). Unconfirmed backstops keep holding without deferring the resolve.
        newly_completed: List[str] = []
        backstopped = self._backstop_adopted(now, newly_completed)

        # 3. CLASSIFY on TIME only (remaining_min needs no fills; orders the market already
        #    finished settle at step 5 on FINAL fills and skip the carve below).
        live = list(self.active_orders.values())
        for o in live:
            o.state = (OrderState.PROTECTED if o.remaining_min(now) <= self.cfg.protect_threshold_min
                       else OrderState.ACTIVE)
        newly_protected = [o for o in live if o.state == OrderState.PROTECTED]

        # 4. ADOPT-or-CANCEL the combo trail (HC5 vs the A6-gate rule). A trail carrying
        #    newly-protected quantity is NEVER cancelled: it is ADOPTED. A purely-active trail is
        #    cancel-replaced -- but the replacement is sized ONLY off venue-confirmed final fills
        #    (behavior change #3): POST the cancel, then HOLD (defer) until the venue's
        #    order_canceled/completed confirmation lands; the single trail read happens then.
        newly_adopted: List[str] = []
        adopted_now: Optional[AdoptedCombo] = None
        if self.trail.is_working:
            if self._trail_carries(newly_protected):
                adopted_now = self._adopt_trail(newly_protected)
                newly_adopted.append(adopted_now.venue_order_id)
            else:
                vid = self.trail.venue_order_id
                if self._retiring is None or self._retiring[0] != vid:
                    self.venue.cancel(vid)
                    self._retiring = (vid, now)
                    self._retire_alert_ts = now
                if not self.fills.is_terminal(vid):
                    if (now - self._retire_alert_ts).total_seconds() >= CANCEL_CONFIRM_ALERT_S:
                        self._retire_alert_ts = now
                        self.venue.cancel(vid)               # re-POST alongside the alert
                        self.alerts.critical({
                            "type": "CANCEL_CONFIRM_OVERDUE", "vid": vid,
                            "held_s": round((now - self._retiring[1]).total_seconds(), 1)})
                    snap = ResolveSnapshot(now=now, breakpoint=now, deferred=True)
                    return snap                              # HOLD: runner retries until confirmed
                # Confirmed terminal -> the ONE authoritative trail read, FINAL by construction
                # (includes any fills that landed during the cancel race -- the B3 0.317 ETH).
                cum = self.fills.cumulative(vid)
                for leg in self.trail.legs:
                    filled, avg = cum.get(leg, (0.0, 0.0))
                    for order, weight in self._trail_attrib.get(leg, []):
                        self._add_market_fill(order, leg, filled * weight, avg)
                self._retiring = None
        self.trail.clear()
        self._trail_attrib = {leg: [] for leg in self.cfg.legs}

        # 5. TERMINAL sweep on FINAL fills (an order the market finished COMPLETEs here even if
        #    step 3 time-classified it PROTECTED -- it is dropped from the carve set below).
        for o in list(self.active_orders.values()):
            if self._settle_terminal(o, now):
                newly_completed.append(o.order_id)
        newly_protected = [o for o in newly_protected if o.order_id in self.active_orders]

        # 5b. Newly-PROTECTED orders: excluded from steps 6-9 (INV8). Residual already covered by
        #    an adopted combo needs NO new order; only an uncovered remainder falls back to the
        #    classic standalone carve-out (duration clamped to the venue minimum).
        for o in newly_protected:
            uncovered = {leg: self._uncovered_residual(o, leg) for leg in o.legs}
            if any(q > self.cfg.min_lot_of(leg) for leg, q in uncovered.items()):
                self._carve_out(o, now, uncovered)
            else:
                self.protected_orders[o.order_id] = o
                self.active_orders.pop(o.order_id, None)
        active = [o for o in self.active_orders.values() if o.state == OrderState.ACTIVE]

        # 6. NET, per leg, independently (HC3 / INV6). Contributions use the UNCOVERED residual
        #    (target - actual - qty still working in adopted combos): the covered share must be
        #    neither crossed nor re-placed, or the venue would fill it twice.
        for o in active:
            o.reset_resolve_flags()
        mids: Dict[LegId, float] = {}
        cross_qty: Dict[LegId, float] = {}
        residuals: Dict[LegId, ResidualSpec] = {}
        for leg in self.cfg.legs:
            contribs = [Contribution(o, o.legs[leg].side, self._uncovered_residual(o, leg))
                        for o in active if leg in o.legs]
            bid, ask = self.md.bbo(leg)
            mid = (bid + ask) / 2.0                         # ONE synced snapshot this instant (INV4)
            mids[leg] = mid
            res = net_leg(leg, contribs, mid)
            cross_qty[leg] = res.cross_qty
            residuals[leg] = res.residual

        # 7. COMPLETE fully-resolved orders + overshoot (residual-based; catches cross-completion).
        for o in list(active):
            if self._settle_terminal(o, now):
                newly_completed.append(o.order_id)
        active = [o for o in self.active_orders.values() if o.state == OrderState.ACTIVE]

        # 8. RE-PACE residual + PLACE ONE combo trail to the next breakpoint.
        breakpoint = (scheduler.next_breakpoint(now, active, next_window_ts)
                      or (now + dt.timedelta(minutes=1)))
        self._place_combo_trail(residuals, now, breakpoint)
        # A SHARED adoption (active co-riders exist) gets the co-riders' re-pace breakpoint as
        # its backstop deadline (user rule); an unshared one waits for the venue (deadline=None).
        if adopted_now is not None and any(oid not in adopted_now.protected_owner_ids
                                           for oid in adopted_now.fifo_order):
            adopted_now.deadline = breakpoint

        # 9. SNAPSHOT for attribution.
        snap = self._snapshot(now, breakpoint, mids, cross_qty, newly_completed, active)
        snap.newly_adopted = newly_adopted
        snap.backstopped_vids = backstopped
        self.snapshots.append(snap)
        return snap

    # ------------------------------------------------------------------ #
    # Protect-time adoption (A6-gate rule: never cancel protected quantity)
    # ------------------------------------------------------------------ #
    def _trail_carries(self, orders: List[Order]) -> bool:
        ids = {o.order_id for o in orders}
        return any(oid in ids for tl in self.trail.legs.values() for oid in tl.contributing_order_ids)

    def _adopt_trail(self, newly_protected: List[Order]) -> AdoptedCombo:
        """Convert the working trail into an AdoptedCombo instead of cancelling it.

        Ingests the fills-so-far HERE (the resolve no longer pre-reads the working trail --
        behavior change #3), then records open shares = each contributor's unfilled slice
        portion (weight x (placed - filled)), with this same cumulative as the delta baseline
        so nothing is ever ingested twice."""
        vid = self.trail.venue_order_id
        cum = self.fills.cumulative(vid)
        prot_ids = {o.order_id for o in newly_protected}
        shares: Dict[LegId, Dict[str, AdoptedShare]] = {}
        contributors: Dict[str, Order] = {}
        for leg, tl in self.trail.legs.items():
            filled, avg = cum.get(leg, (0.0, 0.0))
            for order, weight in self._trail_attrib.get(leg, []):
                self._add_market_fill(order, leg, filled * weight, avg)
            open_total = max(tl.qty - filled, 0.0)
            leg_shares: Dict[str, AdoptedShare] = {}
            for order, weight in self._trail_attrib.get(leg, []):
                contributors[order.order_id] = order
                open_q = open_total * weight
                if open_q > EPS:
                    leg_shares[order.order_id] = AdoptedShare(open_qty=open_q)
            shares[leg] = leg_shares
        # FIFO: protected owners first, then active co-riders; arrival order within each group.
        ordered = sorted(contributors.values(), key=lambda o: o.arrival_seq)
        fifo = ([o.order_id for o in ordered if o.order_id in prot_ids]
                + [o.order_id for o in ordered if o.order_id not in prot_ids])
        ac = AdoptedCombo(venue_order_id=vid, shares=shares, fifo_order=fifo,
                          protected_owner_ids=[o.order_id for o in ordered if o.order_id in prot_ids],
                          last_cum=dict(cum))
        self.adopted.append(ac)
        return ac

    def _uncovered_residual(self, o: Order, leg: LegId) -> float:
        """target - actual - qty still working for this order in adopted combos. This is the only
        residual netting/re-pacing may touch (sizing identity: live venue qty == sum residuals)."""
        covered = sum(sh.remaining for ac in self.adopted
                      for oid, sh in ac.shares.get(leg, {}).items() if oid == o.order_id)
        return max(o.residual_on(leg) - covered, 0.0)

    def _find_order(self, oid: str) -> Optional[Order]:
        return (self.active_orders.get(oid) or self.protected_orders.get(oid)
                or self.completed.get(oid))

    def _ingest_adopted(self, ac: AdoptedCombo) -> None:
        """Delta-ingest an adopted combo's fills and allocate them FIFO (protected first)."""
        cum = self.fills.cumulative(ac.venue_order_id)
        for leg, leg_shares in ac.shares.items():
            cq, cavg = cum.get(leg, (0.0, 0.0))
            lq, lavg = ac.last_cum.get(leg, (0.0, 0.0))
            delta = cq - lq
            if delta <= EPS:
                continue
            # Price of the delta chunk from the two cumulative snapshots.
            dpx = ((cq * cavg - lq * lavg) / delta) if delta > 0 else cavg
            if dpx <= 0:
                dpx = cavg
            remaining = delta
            for oid in ac.fifo_order:
                sh = leg_shares.get(oid)
                if sh is None or sh.remaining <= EPS:
                    continue
                take = min(remaining, sh.remaining)
                o = self._find_order(oid)
                if o is not None and leg in o.legs:
                    self._add_market_fill(o, leg, take, dpx)
                sh.allocated += take
                remaining -= take
                if remaining <= EPS:
                    break
        ac.last_cum = dict(cum)

    def _owner_live_coverage(self, oid: str) -> bool:
        """Does this protected owner still have working venue quantity elsewhere (another adopted
        combo share, or an unfilled standalone)? If so, a forced settle must NOT shortfall it."""
        if any(sh.remaining > EPS for ac in self.adopted
               for shares in ac.shares.values() for o2, sh in shares.items() if o2 == oid):
            return True
        return any(spo.owner_order_id == oid
                   and any(pl.qty - pl.filled_qty > EPS for pl in spo.legs.values())
                   for spo in self.protected)

    def _settle_adopted_owners(self, ac: AdoptedCombo, forced: bool) -> List[str]:
        """Settle an adopted combo's protected owners after its final ingest. ``forced`` (backstop
        or venue-stopped-short) settles a still-short owner as DONE_WITH_SHORTFALL + CRITICAL --
        unless other live coverage (another adopted share / an unfilled standalone) may still
        fill it, in which case that order's own terminal event settles it later."""
        done: List[str] = []
        for oid in ac.protected_owner_ids:
            o = self.protected_orders.get(oid)
            if o is None:
                continue
            spo_fill = {leg: sum(spo.legs[leg].filled_qty for spo in self.protected
                                 if spo.owner_order_id == oid and leg in spo.legs)
                        for leg in o.legs}
            residuals = {leg: o.residual_on(leg) - spo_fill[leg] for leg in o.legs}
            if all(r <= EPS for r in residuals.values()):
                o.state = OrderState.COMPLETE
            elif all(r <= self.cfg.min_lot_of(leg) for leg, r in residuals.items()):
                o.state = OrderState.DONE_WITH_SHORTFALL
            elif forced and not self._owner_live_coverage(oid):
                o.state = OrderState.DONE_WITH_SHORTFALL
                self.alerts.critical({
                    "type": "PROTECTED_SHORTFALL", "order_id": oid, "vid": ac.venue_order_id,
                    "residuals": {leg.name: r for leg, r in residuals.items()},
                    "models": list(o.member_models) if o.member_models else [oid],
                })
            else:
                continue                                    # other coverage still working; settle later
            self.completed[oid] = o
            self.protected_orders.pop(oid, None)
            done.append(oid)
        return done

    def _recover_uncovered_protected(self, ac: AdoptedCombo, now: dt.datetime) -> None:
        """An adopted combo died (backstop / venue-stopped-short) -- any still-protected order
        that was counting on its shares may now hold uncovered residual with NO working venue
        order (the A6 stranding pattern via a new path). Give that remainder the classic
        fallback standalone (venue-minimum duration clamp)."""
        seen = set()
        for leg_shares in ac.shares.values():
            seen.update(leg_shares.keys())
        for oid in seen:
            o = self.protected_orders.get(oid)
            if o is None:
                continue
            uncovered: Dict[LegId, float] = {}
            for leg in o.legs:
                spo_fill = sum(spo.legs[leg].filled_qty for spo in self.protected
                               if spo.owner_order_id == oid and leg in spo.legs)
                spo_open = sum(max(spo.legs[leg].qty - spo.legs[leg].filled_qty, 0.0)
                               for spo in self.protected
                               if spo.owner_order_id == oid and leg in spo.legs)
                adopted_cover = sum(sh.remaining for ac2 in self.adopted
                                    for oid2, sh in ac2.shares.get(leg, {}).items() if oid2 == oid)
                uncovered[leg] = max(o.residual_on(leg) - spo_fill - spo_open - adopted_cover, 0.0)
            if any(q > self.cfg.min_lot_of(leg) for leg, q in uncovered.items()):
                self._carve_out(o, now, uncovered)

    def _backstop_adopted(self, now: dt.datetime, newly_completed: List[str]) -> List[str]:
        """Cancel adopted combos past their deadline (user rule) and settle their owners --
        but only once the venue CONFIRMS the cancel (behavior change #3). Unconfirmed backstops
        keep holding on their own (they do not defer the rest of the resolve)."""
        backstopped: List[str] = []
        for ac in list(self.adopted):
            if ac.deadline is None or now < ac.deadline:
                continue
            if ac.cancel_sent_ts is None:
                self.venue.cancel(ac.venue_order_id)
                ac.cancel_sent_ts = now
                ac.backstop_alert_ts = now
            if not self.fills.is_terminal(ac.venue_order_id):
                if (now - ac.backstop_alert_ts).total_seconds() >= CANCEL_CONFIRM_ALERT_S:
                    ac.backstop_alert_ts = now
                    self.venue.cancel(ac.venue_order_id)     # re-POST alongside the alert
                    self.alerts.critical({
                        "type": "CANCEL_CONFIRM_OVERDUE", "vid": ac.venue_order_id,
                        "held_s": round((now - ac.cancel_sent_ts).total_seconds(), 1)})
                continue                                     # hold this combo; resolve proceeds
            self._ingest_adopted(ac)                         # FINAL delta (venue-confirmed)
            self.adopted.remove(ac)
            newly_completed.extend(self._settle_adopted_owners(ac, forced=True))
            self._recover_uncovered_protected(ac, now)       # coverage died -> fallback standalone
            backstopped.append(ac.venue_order_id)
        return backstopped

    # ------------------------------------------------------------------ #
    # Early completion (venue ``order_completed`` event; user decision at the A5 gate).
    # ------------------------------------------------------------------ #
    def sweep_venue_complete(self, vid: str, now: dt.datetime) -> Optional[List[str]]:
        """The venue reported combo ``vid`` terminal -- settle whoever it finished, NOW, instead
        of waiting for the horizon breakpoint.

        Preserves the single-ingestion invariant (see ``_true_up``): the trail's cumulative fills
        are ingested here exactly once, then the trail is cleared so the next resolve cannot
        re-ingest them. Nothing is cancelled (the combo is already terminal at the venue) and
        nothing is re-paced (a partially-done order's residual still waits for its breakpoint --
        TWAP semantics unchanged). Netting is untouched: crossing sizes against target-actual
        residuals, and a fully-filled order's residual is 0 wherever it lives.

        Returns None when ``vid`` is not this engine's (legacy combo, already-retired trail,
        duplicate delivery -- caller ignores); else the newly-completed order ids.
        """
        done: List[str] = []
        if self._retiring is not None and self._retiring[0] == vid:
            return None                                      # deferred resolve owns this vid's final read
        if self.trail.is_working and self.trail.venue_order_id == vid:
            cum = self.fills.cumulative(vid)                     # ingest ONCE (as _true_up would)
            for leg in self.trail.legs:
                filled, avg = cum.get(leg, (0.0, 0.0))
                for order, weight in self._trail_attrib.get(leg, []):
                    self._add_market_fill(order, leg, filled * weight, avg)
            self.trail.clear()                                   # retire: next resolve must not re-ingest
            self._trail_attrib = {leg: [] for leg in self.cfg.legs}
            for o in list(self.active_orders.values()):
                if self._settle_terminal(o, now):
                    done.append(o.order_id)
            return done

        for ac in list(self.adopted):
            if ac.venue_order_id != vid:
                continue
            self._ingest_adopted(ac)                             # final delta
            self.adopted.remove(ac)
            # Venue terminal: owners settle COMPLETE if made whole, else (venue stopped short)
            # DONE_WITH_SHORTFALL + CRITICAL -- nothing will ever fill them again.
            done.extend(self._settle_adopted_owners(ac, forced=True))
            self._recover_uncovered_protected(ac, now)           # coverage died -> fallback standalone
            # Active co-riders the final allocation made whole complete now too.
            for o in list(self.active_orders.values()):
                if self._settle_terminal(o, now):
                    done.append(o.order_id)
            return done

        for spo in self.protected:
            if spo.venue_order_id != vid:
                continue
            cum = self.fills.cumulative(vid)                     # idempotent assignment (as _true_up)
            for leg, pleg in spo.legs.items():
                filled, avg = cum.get(leg, (0.0, 0.0))
                pleg.filled_qty = filled
                pleg.vwap_px = avg
            o = self.protected_orders.get(spo.owner_order_id)
            if o is not None and self._settle_protected_owner(o, spo):
                done.append(o.order_id)
            return done
        return None

    def _settle_protected_owner(self, o: Order, spo: StandaloneProtectedOrder) -> bool:
        """Terminal check for a carved-out order: its standalone fills live on the spo's
        ProtectedLegs, not the order's LegTargets, so the residual is order-residual minus the
        standalone's own fills (mirrors attribution.order_fills). INV5: nothing cancelled."""
        rem = {leg: o.legs[leg].residual - (spo.legs[leg].filled_qty if leg in spo.legs else 0.0)
               for leg in o.legs}
        if all(r <= EPS for r in rem.values()):
            o.state = OrderState.COMPLETE
        elif all(r <= self.cfg.min_lot_of(leg) for leg, r in rem.items()):
            o.state = OrderState.DONE_WITH_SHORTFALL
        else:
            return False
        self.completed[o.order_id] = o
        self.protected_orders.pop(o.order_id, None)
        return True

    # ------------------------------------------------------------------ #
    # Attribution (SPEC Sec.8) -- per-leg blended fill price for any order
    # ------------------------------------------------------------------ #
    def attribution(self, order_id: str) -> Dict[LegId, LegFill]:
        o = (self.active_orders.get(order_id) or self.protected_orders.get(order_id)
             or self.completed.get(order_id))
        if o is None:
            raise KeyError(order_id)
        spos = [p for p in self.protected if p.owner_order_id == order_id]
        return order_fills(o, spos)

    def model_allocations(self, order_id: str) -> Dict[str, Dict[LegId, float]]:
        """Split a grouped order's executed quantity back to its member models (SPEC Sec.9).

        Fixed-order FIFO per leg: front models get their full intended quantity; the LAST model
        bears any sub-lot shortfall. Executed per leg comes from the attribution blend.
        """
        o = (self.active_orders.get(order_id) or self.protected_orders.get(order_id)
             or self.completed.get(order_id))
        if o is None:
            raise KeyError(order_id)
        if not o.member_models:
            return {}
        fills = order_fills(o, [p for p in self.protected if p.owner_order_id == order_id])
        result: Dict[str, Dict[LegId, float]] = {m: {} for m in o.member_models}
        for leg in o.legs:
            executed = fills[leg].total_qty
            intended = [o.member_qty.get(m, {}).get(leg, 0.0) for m in o.member_models]
            for m, a in zip(o.member_models, dust.allocate_grouped_fifo(intended, executed)):
                result[m][leg] = a
        return result

    # ------------------------------------------------------------------ #
    # Step 2 -- true-up
    # ------------------------------------------------------------------ #
    def _true_up(self, now: dt.datetime) -> None:
        # The working TRAIL is deliberately NOT read here (behavior change #3, B3 gate): its
        # single authoritative ingestion happens post-cancel-confirm (resolve step 4) or at
        # adoption -- reading a still-working order invites the cancel-race gap (D3, seen live:
        # 0.317 ETH filled between a pre-cancel read and the venue-side halt).

        # Adopted combos live ACROSS resolves -> delta ingestion (FIFO, protected first).
        for ac in self.adopted:
            self._ingest_adopted(ac)

        # Standalone PROTECTED combos: each leg priced on its OWN fills (no cross / no alloc, Sec.8).
        for spo in self.protected:
            cum = self.fills.cumulative(spo.venue_order_id)
            for leg, pleg in spo.legs.items():
                filled, avg = cum.get(leg, (0.0, 0.0))
                pleg.filled_qty = filled
                pleg.vwap_px = avg

    @staticmethod
    def _add_market_fill(order: Order, leg: LegId, share_qty: float, price: float) -> None:
        if share_qty <= 0:
            return
        lt = order.legs[leg]
        new_filled = lt.filled_qty + share_qty
        if new_filled > 0:
            lt.vwap_px = (lt.vwap_px * lt.filled_qty + price * share_qty) / new_filled
        lt.filled_qty = new_filled

    # ------------------------------------------------------------------ #
    # Step 5 -- carve-out (Sec.7) -- one combo per protected order
    # ------------------------------------------------------------------ #
    def _carve_out(self, o: Order, now: dt.datetime,
                   uncovered: Optional[Dict[LegId, float]] = None) -> None:
        # True wall-clock end -> the standalone runs to the order's real end (may overrun); NOT
        # snapped, so the HLC/3 benchmark window is preserved (Sec.8). FALLBACK path since the
        # A6-gate adoption rule: only residual NOT covered by a running (adopted) combo lands
        # here, and the duration is clamped to the venue minimum (a ~0s window 422s otherwise).
        end_ts = scheduler.horizon_end(o)
        true_rem_s = max((end_ts - now).total_seconds(), 0.0)
        spo_legs: Dict[LegId, ProtectedLeg] = {}
        for leg in o.legs:
            lt = o.legs[leg]
            rem = uncovered[leg] if uncovered is not None else lt.residual
            if rem > self.cfg.min_lot_of(leg):
                spo_legs[leg] = ProtectedLeg(side=lt.side, qty=rem)
        if spo_legs:
            submit_legs = self._with_dust_legs({leg: (pl.side, pl.qty) for leg, pl in spo_legs.items()})
            vid = self.venue.submit_combo(submit_legs, max(int(round(true_rem_s)), VENUE_MIN_DURATION_S))
            self.protected.append(StandaloneProtectedOrder(
                venue_order_id=vid, owner_order_id=o.order_id, end_ts=end_ts, legs=spo_legs))
        # Self-contained from here; remove from the ACTIVE set (INV8).
        self.protected_orders[o.order_id] = o
        self.active_orders.pop(o.order_id, None)

    # ------------------------------------------------------------------ #
    # Step 7 -- terminal classification (residual-based + overshoot)
    # ------------------------------------------------------------------ #
    def _settle_terminal(self, o: Order, now: dt.datetime) -> bool:
        """COMPLETE / DONE_WITH_SHORTFALL / overshoot-alert. Returns True if the order terminated."""
        # Overshoot (algo overshot target on a leg): CRITICAL alert, MUST NOT auto-trade out (Sec.9).
        overshoot = [leg for leg in o.legs
                     if (o.legs[leg].filled_qty + o.legs[leg].crossed_qty) - o.legs[leg].qty
                     > self.cfg.min_lot_of(leg)]
        if overshoot:
            for leg in overshoot:
                self._emit_overshoot_alert(o, leg)
            o.state = OrderState.COMPLETE
            self._move_to_completed(o)
            return True

        residuals = {leg: o.residual_on(leg) for leg in o.legs}
        if all(r <= EPS for r in residuals.values()):
            o.state = OrderState.COMPLETE                       # fully resolved on every leg (INV7)
            self._move_to_completed(o)
            return True
        if (all(r <= self.cfg.min_lot_of(leg) for leg, r in residuals.items())
                and any(r > EPS for r in residuals.values())):
            o.state = OrderState.DONE_WITH_SHORTFALL            # sub-lot dust (Sec.9)
            self._move_to_completed(o)
            return True
        return False

    def _emit_overshoot_alert(self, o: Order, leg: LegId) -> None:
        lt = o.legs[leg]
        signed_delta = (lt.filled_qty + lt.crossed_qty) - lt.qty   # > 0 == overshoot (Sec.9)
        group = list(o.member_models) if o.member_models else [o.order_id]
        self.alerts.critical(overshoot_payload(leg, signed_delta, group))   # CRITICAL; no auto-trade

    def _move_to_completed(self, o: Order) -> None:
        self.completed[o.order_id] = o
        self.active_orders.pop(o.order_id, None)

    # ------------------------------------------------------------------ #
    # Step 8 -- combo trail placement
    # ------------------------------------------------------------------ #
    def _with_dust_legs(self, legs: Dict[LegId, Tuple[SideEnum, float]]) -> Dict[LegId, Tuple[SideEnum, float]]:
        """Ensure every configured leg is present (venue rejects zero-qty legs) by dusting absent ones."""
        out = dict(legs)
        for leg in self.cfg.legs:
            if leg not in out:
                out[leg] = (SideEnum.BUY, DUST_QTY)
        return out

    def _place_combo_trail(self, residuals: Dict[LegId, ResidualSpec], now: dt.datetime,
                           breakpoint: dt.datetime) -> None:
        trail_legs: Dict[LegId, TrailLeg] = {}
        attrib: Dict[LegId, List[Tuple[Order, float]]] = {leg: [] for leg in self.cfg.legs}
        for leg in self.cfg.legs:
            res = residuals.get(leg)
            if res is None or res.side is None or res.qty <= self.cfg.min_lot_of(leg):
                continue                                        # no residual, or sub-lot dust -> skip leg
            owner_orders = [ow.order for ow in res.owners]
            # Slice qty so this leg runs at the SUM of its contributors' per-order rates to the
            # breakpoint (S1). Lift a too-small slice to one min_lot so a real residual progresses.
            slice_qty = pacing.slice_target_qty(owner_orders, leg, now, breakpoint)
            place_qty = min(res.qty, max(slice_qty, self.cfg.min_lot_of(leg)))
            trail_legs[leg] = TrailLeg(side=res.side, qty=place_qty,
                                       contributing_order_ids=[o.order_id for o in owner_orders])
            total_pace = sum(pacing.scheduled_pace(o, leg, now) for o in owner_orders)
            if total_pace > 0:
                attrib[leg] = [(o, pacing.scheduled_pace(o, leg, now) / total_pace) for o in owner_orders]
            else:
                w = 1.0 / len(owner_orders)
                attrib[leg] = [(o, w) for o in owner_orders]

        if not trail_legs:
            return                                              # nothing to work this resolve

        submit_legs = self._with_dust_legs({leg: (tl.side, tl.qty) for leg, tl in trail_legs.items()})
        horizon_s = max(int(round((breakpoint - now).total_seconds())), 1)   # true wall-clock slice
        vid = self.venue.submit_combo(submit_legs, horizon_s)
        self.trail.venue_order_id = vid
        self.trail.legs = trail_legs
        self.trail.end_ts = breakpoint
        self._trail_attrib = attrib

    # ------------------------------------------------------------------ #
    # Step 9 -- snapshot (per-leg VIEW of the single combo trail)
    # ------------------------------------------------------------------ #
    def _snapshot(self, now, breakpoint, mids, cross_qty, newly_completed, active) -> ResolveSnapshot:
        trail: Dict[LegId, Optional[dict]] = {}
        vid = self.trail.venue_order_id
        for leg in self.cfg.legs:
            if self.trail.is_working and leg in self.trail.legs:
                tl = self.trail.legs[leg]
                trail[leg] = {"side": tl.side, "qty": tl.qty, "vid": vid,
                              "contributing": list(tl.contributing_order_ids)}
            else:
                trail[leg] = None
        return ResolveSnapshot(
            now=now, breakpoint=breakpoint, mids=mids, cross_qty=cross_qty, trail=trail, trail_vid=vid,
            protected_vids=[spo.venue_order_id for spo in self.protected],
            newly_completed=newly_completed,
            active_ids=[o.order_id for o in active],
            adopted_vids=[ac.venue_order_id for ac in self.adopted],
        )
