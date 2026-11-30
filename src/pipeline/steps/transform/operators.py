"""Cell-level operations for the transform step. Pure functions: no I/O, no file formats.

A "cell" is whatever the reader produced: a `str` for CSV; str, int, float, bool, None, list or
dict for JSON. The set of operations is closed (see `FilterOp` in the pipeline spec); nothing
here evaluates user-supplied expressions.

Rules worth knowing:
- Comparing with a *number* converts the cell to a number. A non-empty cell that is not a
  number raises CellError (the step turns it into a permanent error with the row number).
- Comparing with a *string* compares text.
- An empty cell (None, "", whitespace only, [] or {}) never matches a comparison, except `ne`.
  Use `is_empty` / `not_empty` to test for blanks explicitly.
"""

import json
import math
import operator
from collections.abc import Callable
from typing import Any

from pipeline.domain.pipeline_spec import Scalar


class CellError(ValueError):
    """A cell cannot be used the way a condition needs (for example "abc" as a number)."""


_COMPARATORS: dict[str, Callable[[Any, Any], bool]] = {
    "eq": operator.eq,
    "ne": operator.ne,
    "gt": operator.gt,
    "gte": operator.ge,
    "lt": operator.lt,
    "lte": operator.le,
}


def is_empty(cell: Any) -> bool:
    if cell is None:
        return True
    if isinstance(cell, str):
        return cell.strip() == ""
    if isinstance(cell, list | dict):
        return len(cell) == 0
    return False  # 0 and false are values, not blanks


def to_text(cell: Any) -> str:
    if cell is None:
        return ""
    if isinstance(cell, bool):  # before int: bool is a subclass of int
        return "true" if cell else "false"
    if isinstance(cell, str):
        return cell
    if isinstance(cell, int | float):
        return str(cell)
    return json.dumps(cell, ensure_ascii=False)


def to_number(cell: Any) -> float:
    if isinstance(cell, bool):
        raise CellError(f"cannot read {to_text(cell)!r} as a number")
    if isinstance(cell, int | float):
        number = float(cell)
    elif isinstance(cell, str):
        try:
            number = float(cell.strip())
        except ValueError:
            raise CellError(f"cannot read {cell!r} as a number") from None
    else:
        raise CellError(f"cannot read {to_text(cell)!r} as a number")
    if not math.isfinite(number):
        raise CellError(f"cannot read {cell!r} as a number")
    return number


def matches(op: str, cell: Any, value: Scalar | list[Scalar] | None) -> bool:
    """Evaluate one filter condition against one cell."""
    if op == "is_empty":
        return is_empty(cell)
    if op == "not_empty":
        return not is_empty(cell)
    if op == "contains":
        return not is_empty(cell) and str(value) in to_text(cell)
    if op == "in":
        assert isinstance(value, list)
        return any(_compare("eq", cell, candidate) for candidate in value)
    assert not isinstance(value, list) and value is not None
    return _compare(op, cell, value)


def _compare(op: str, cell: Any, value: Scalar) -> bool:
    if is_empty(cell):
        return op == "ne"
    if isinstance(value, int | float):
        return _COMPARATORS[op](to_number(cell), float(value))
    return _COMPARATORS[op](to_text(cell), value)


def apply_transform(op: str, cell: Any) -> Any:
    """upper / lower / trim. Only strings are changed; other values pass through untouched."""
    if not isinstance(cell, str):
        return cell
    if op == "upper":
        return cell.upper()
    if op == "lower":
        return cell.lower()
    if op == "trim":
        return cell.strip()
    raise ValueError(f"unknown transform: {op}")  # unreachable: the spec restricts ops
