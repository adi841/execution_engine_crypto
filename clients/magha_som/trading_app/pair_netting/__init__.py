"""Pair-Order Netting Execution System (magha_som).

Implements SPEC_pair_order_netting.md: a two-leg (spread) TWAP execution engine
that holds ONE consolidated TWAP per leg, crosses opposing flow internally at the
synced BBO-mid, nets per-leg independently with min() (HC3), sizes by absolute
target-minus-actual every re-solve (HC4), and carves out <60s-remaining orders into
their own untouched venue TWAP (Sec.7).

The netting/resolve logic here is pure (operates on in-memory data; no REST/SHM/WS
calls inside). `TradingApplication` injects the side-effects (venue submit/cancel,
BBO, fills, clock, alerts) when wiring the engine live.
"""
