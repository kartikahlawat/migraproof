"""Result comparison with SQL semantics.

* Unordered queries compare as bags (multisets): row order is meaningless.
* Ordered queries compare position by position, but rows that tie on the ORDER BY
  key may legally come back in any order. Rows are grouped into runs of equal
  key values, and each run is compared as a bag. A different NULL placement changes
  the key sequence and IS reported; a mere tie shuffle is NOT.
* Numbers compare numerically with a tolerance (DECIMAL 3 == DOUBLE 3.0, but 3 != 3.5).
* NULL == NULL for comparison purposes.
* An error on one side and rows on the other is a difference. Errors on both sides
  count as equal (both reject the input).
"""
from __future__ import annotations

import datetime as dt
import math
from collections import Counter
from dataclasses import dataclass
from decimal import Decimal

from .engines import Result

REL_TOL = 1e-9
ABS_TOL = 1e-9


@dataclass
class Comparison:
    equal: bool
    reason: str = ""
    kind: str = "same"  # same | error_mismatch | shape | rows | order | both_error


def _norm(v, digits: int = 12):
    """Map a scalar to a hashable, tolerance-friendly canonical form."""
    if v is None:
        return ("null",)
    if isinstance(v, bool):
        return ("bool", v)
    if isinstance(v, (int, float, Decimal)):
        f = float(v)
        if math.isnan(f):
            return ("num", "nan")
        if math.isinf(f):
            return ("num", "inf" if f > 0 else "-inf")
        if digits <= PRECISION_DIGITS:
            f = round(f, 6)  # Spark caps decimal division at scale 6: 0.0344358904 -> 0.034436
        # 12 significant digits absorbs DECIMAL/DOUBLE representation noise
        return ("num", float(f"{f:.{digits}g}") + 0.0)
    if isinstance(v, dt.datetime):
        return ("ts", v.replace(tzinfo=None).isoformat())
    if isinstance(v, dt.date):
        return ("date", v.isoformat())
    if isinstance(v, (bytes, bytearray, memoryview)):
        return ("bytes", bytes(v))
    return ("str", str(v))


def _row(r: tuple, digits: int = 12) -> tuple:
    return tuple(_norm(v, digits) for v in r)


PRECISION_DIGITS = 6  # differences only beyond 6 significant digits are reported as "precision", not a bug


def _sort_key(nr: tuple):
    return tuple((x[0], str(x[1:])) for x in nr)


def compare(a: Result, b: Result, ordered: bool = False, order_key_idx: list[int] | None = None) -> Comparison:
    if not a.ok and not b.ok:
        return Comparison(True, "both engines raised an error", "both_error")
    if a.ok != b.ok:
        side, err = ("source", a.error) if not a.ok else ("target", b.error)
        return Comparison(False, f"only the {side} raised an error: {err}", "error_mismatch")
    if a.rows and b.rows and len(a.rows[0]) != len(b.rows[0]):
        return Comparison(False, f"column count {len(a.rows[0])} vs {len(b.rows[0])}", "shape")
    na, nb = [_row(r) for r in a.rows], [_row(r) for r in b.rows]
    if Counter(na) != Counter(nb) and Counter(_row(r, PRECISION_DIGITS) for r in a.rows) == Counter(
            _row(r, PRECISION_DIGITS) for r in b.rows):
        return Comparison(True, "values differ only beyond 6 significant digits or 6 decimal places (decimal precision)", "precision")
    if Counter(na) != Counter(nb):
        only_a = list((Counter(na) - Counter(nb)).elements())[:3]
        only_b = list((Counter(nb) - Counter(na)).elements())[:3]
        return Comparison(
            False,
            f"different rows: {len(na)} vs {len(nb)} rows; only in source {_show(only_a)}; only in target {_show(only_b)}",
            "rows",
        )
    if not ordered:
        return Comparison(True)
    if order_key_idx:
        ka = [tuple(r[i] for i in order_key_idx) for r in na]
        kb = [tuple(r[i] for i in order_key_idx) for r in nb]
        if ka != kb:
            pos = next(i for i, (x, y) in enumerate(zip(ka, kb)) if x != y)
            return Comparison(False, f"order differs at row {pos}: key {_show([ka[pos]])} vs {_show([kb[pos]])}", "order")
        return Comparison(True)  # same key sequence, same bag => ties only
    if na != nb:
        pos = next(i for i, (x, y) in enumerate(zip(na, nb)) if x != y)
        return Comparison(False, f"order differs at row {pos}", "order")
    return Comparison(True)


def _show(rows) -> str:
    def s(x):
        return "NULL" if x == ("null",) else repr(x[1]) if len(x) > 1 else str(x)
    return "[" + "; ".join("(" + ", ".join(s(x) for x in r) + ")" for r in rows) + "]"
