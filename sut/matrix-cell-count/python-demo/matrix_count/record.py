"""Python port of MlRecord.java: counts and result JSON of one record."""

import numpy as np
import orjson


class MlRecord:
    __slots__ = ("zeros", "ones", "parse_error", "result")

    def __init__(self) -> None:
        self.zeros = 0
        self.ones = 0
        self.parse_error = 0
        self.result = None


def from_json(raw: bytes, iterations: int = 0) -> MlRecord:
    """With iterations > 0 the matrix is first advanced that many Game of Life generations."""
    record = MlRecord()
    try:
        document = orjson.loads(raw)
        matrix = document.get("matrix") if isinstance(document, dict) else None
        if not isinstance(matrix, list):
            record.parse_error = 1
            return record
        if iterations > 0:
            matrix = _simulate(record, matrix, iterations)
            if matrix is None:
                return record
        else:
            for row in matrix:
                # Jackson yields no cells for a non-array row.
                if isinstance(row, list):
                    record.zeros += row.count(0)
                    record.ones += row.count(1)
        record.result = orjson.dumps(
            {"seq": document.get("seq"), "timestamp_ms": document.get("timestamp_ms"), "matrix": matrix},
            option=orjson.OPT_SERIALIZE_NUMPY,
        )
    except Exception:
        # Not logged, it would flood the logs at load-test rates.
        record.parse_error = 1
    return record


def _simulate(record: MlRecord, matrix: list, iterations: int):
    """Toroidal board, 1 = alive; returns the final board, or None if the matrix is ragged."""
    cols = len(matrix[0]) if matrix else 0
    if any(not isinstance(row, list) or len(row) != cols for row in matrix):
        record.parse_error = 1
        return None
    # dtype=object keeps 0.5 or "1" from counting as alive, like Java's asInt().
    board = (np.array(matrix, dtype=object).reshape(len(matrix), cols) == 1).astype(np.uint8)
    for _ in range(iterations):
        n = sum(
            np.roll(board, (dr, dc), (0, 1))
            for dr in (-1, 0, 1)
            for dc in (-1, 0, 1)
            if dr or dc
        )
        board = ((n == 3) | ((n == 2) & (board == 1))).astype(np.uint8)
    record.ones = int(board.sum())
    record.zeros = board.size - record.ones
    return board
