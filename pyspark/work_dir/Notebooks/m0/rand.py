"""Partition-stable randomness.

Every draw is xxhash64(key, purpose label, seed) mapped into [0, 1).
The same key and label always return the same number, whatever the
partitioning. Do not use Spark's rand() for generated values.
"""

from pyspark.sql import functions as F

_MOD = 1_000_003


def unit(*cols, label: str, seed: int):
    """Column of floats in [0, 1). ``cols`` are the entity key."""
    parts = [c.cast("string") for c in cols]
    parts.append(F.lit(str(label)))
    parts.append(F.lit(str(int(seed))))
    hashed = F.xxhash64(*parts)
    return F.pmod(hashed, F.lit(_MOD)) / F.lit(float(_MOD))


def normal4(*cols, label: str, seed: int):
    """Average of four independent draws. Centered near 0.5."""
    draws = [unit(*cols, label=f"{label}:{i}", seed=seed) for i in range(4)]
    total = draws[0]
    for draw in draws[1:]:
        total = total + draw
    return total / F.lit(4.0)


def weighted(u_col, choices):
    """Map a [0, 1) column onto labelled choices.

    ``choices`` is a list of ``(value, weight)``. Weights are renormalized.
    """
    total = float(sum(weight for _, weight in choices))
    if total <= 0:
        raise ValueError("weights must be positive")
    expr = None
    cum = 0.0
    for value, weight in choices[:-1]:
        cum += weight / total
        expr = (
            F.when(u_col < F.lit(cum), F.lit(value))
            if expr is None
            else expr.when(u_col < F.lit(cum), F.lit(value))
        )
    return expr.otherwise(F.lit(choices[-1][0]))
