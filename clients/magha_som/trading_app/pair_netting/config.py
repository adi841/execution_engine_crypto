"""Engine configuration (SPEC Sec.4 -- config lives behind the ports).

Plain values only; live adapters fill these from configObject / SYMBOL_INFO_DICT at wiring
time (Step 9). The core engine depends only on this and the ports.
"""

from dataclasses import dataclass, field
from typing import Dict, Tuple

from .domain import LegId


@dataclass
class EngineConfig:
    """Per-pair engine config (one configured spread pair, e.g. BTC-ETH; SPEC Sec.1/Sec.12)."""

    min_lot: Dict[LegId, float]                      # per-leg minimum lot (SYMBOL_INFO_DICT["min_order_size"])
    legs: Tuple[LegId, ...] = (LegId.LEG_A, LegId.LEG_B)
    symbols: Dict[LegId, str] = field(default_factory=dict)   # leg -> venue symbol (adapters only)
    protect_threshold_min: float = 1.0               # <60s == final minute -> PROTECTED (SPEC Sec.6/S6)
    accum_window_s: int = 5                           # the :05 accumulation window (SPEC Sec.8)

    def min_lot_of(self, leg: LegId) -> float:
        return self.min_lot[leg]
