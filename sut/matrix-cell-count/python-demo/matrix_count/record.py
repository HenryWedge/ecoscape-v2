"""0/1 counts for one record - the Python port of MlRecord.java.

Payload: {"seq": 0, "timestamp_ms": ..., "matrix": [[0,1,...], ...]}
"""

import orjson


class MlRecord:
    __slots__ = ("zeros", "ones", "parse_error")

    def __init__(self) -> None:
        self.zeros = 0
        self.ones = 0
        self.parse_error = 0


def from_json(raw: bytes) -> MlRecord:
    """Count the 0 and 1 cells, keeping MlRecord.fromJson's semantics.

    A missing or non-array "matrix" and any exception are parse errors; cells
    that are neither 0 nor 1 are counted as neither. Failures are not logged
    because at load-test rates they would flood the logs.
    """
    record = MlRecord()
    try:
        document = orjson.loads(raw)
        matrix = document.get("matrix") if isinstance(document, dict) else None
        if not isinstance(matrix, list):
            record.parse_error = 1
            return record

        zeros = 0
        ones = 0
        for row in matrix:
            # Jackson yields no children for a non-array row: no counts, no error.
            if not isinstance(row, list):
                continue
            # list.count() is a C loop and 0/1 are interned, so ~8x a nested loop.
            zeros += row.count(0)
            ones += row.count(1)

        record.zeros = zeros
        record.ones = ones
    except Exception:
        record.parse_error = 1
    return record
