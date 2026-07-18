"""Overshoot alerting (SPEC Sec.9).

When the third-party algo OVERSHOOTS a leg's target (filled > target), the system emits a
CRITICAL alert for manual square-off via the exchange GUI and MUST NOT auto-trade out of the
overshoot (Sec.9/Sec.12 -- auto square-off is out of scope). The payload MUST include the leg,
the signed filled-vs-target delta, and the order group, so the operator can square off without
reconstructing the clip.
"""

from typing import Iterable

from .domain import LegId


def overshoot_payload(leg: LegId, signed_delta: float, order_group: Iterable[str]) -> dict:
    """Build the CRITICAL overshoot alert payload (SPEC Sec.9).

    ``signed_delta`` = (filled + crossed) - target on the leg; positive == overshoot.
    """
    return {
        "type": "overshoot",
        "severity": "critical",
        "leg": leg,
        "signed_delta": signed_delta,
        "order_group": list(order_group),
    }
