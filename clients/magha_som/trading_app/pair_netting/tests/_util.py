"""Shared helpers for the pair_netting deterministic test scripts.

These are plain ``assert`` scripts (repo `testing/` style), not a pytest suite -- run
each directly:  python clients/magha_som/trading_app/pair_netting/tests/test_domain.py

They lock down the SPEC Sec.10 exact-number scenarios and the Sec.5 invariants for the
*deterministic* core, which cannot be asserted reliably against the live testnet.
"""

import os
import sys

# Put the repo root on sys.path so absolute imports (utils.*, clients.*) resolve when
# the script is run directly. tests -> pair_netting -> trading_app -> magha_som ->
# clients -> <repo root>  == 5 levels up.
_REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), *([".."] * 5)))
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

EPS = 1e-9


def approx(a: float, b: float, tol: float = EPS) -> bool:
    return abs(a - b) <= tol


def check(cond: bool, msg: str) -> None:
    if not cond:
        raise AssertionError(msg)


def banner(name: str) -> None:
    print(f"[ {name} ] ...", end=" ")


def ok() -> None:
    print("OK")
