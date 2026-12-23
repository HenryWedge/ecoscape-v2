package org.thesis.flink.demo;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;

/** Counts and result JSON of one record; a Flink POJO, so public fields and a no-arg constructor. */
public class MlRecord {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    public long zeros;
    public long ones;
    public int parseError;
    public byte[] result;

    public MlRecord() {}

    /** With iterations > 0 the matrix is first advanced that many Game of Life generations. */
    public static MlRecord fromJson(String line, int iterations) {
        MlRecord record = new MlRecord();
        try {
            JsonNode document = MAPPER.readTree(line);
            JsonNode matrix = document.get("matrix");
            if (matrix == null || !matrix.isArray()) {
                record.parseError = 1;
                return record;
            }
            if (iterations > 0) {
                matrix = simulate(record, matrix, iterations);
                if (matrix == null) return record;
            } else {
                for (JsonNode row : matrix) {
                    for (JsonNode cell : row) {
                        int value = cell.asInt(-1);
                        if (value == 0) record.zeros++;
                        else if (value == 1) record.ones++;
                    }
                }
            }
            ObjectNode out = MAPPER.createObjectNode();
            out.set("seq", document.get("seq"));
            out.set("timestamp_ms", document.get("timestamp_ms"));
            out.set("matrix", matrix);
            record.result = MAPPER.writeValueAsBytes(out);
        } catch (Exception e) {
            // Not logged, it would flood the logs at load-test rates.
            record.parseError = 1;
        }
        return record;
    }

    /** Toroidal board, 1 = alive; returns the final board, or null if the matrix is ragged. */
    private static JsonNode simulate(MlRecord record, JsonNode matrix, int iterations) {
        int rows = matrix.size();
        int cols = rows == 0 ? 0 : matrix.get(0).size();
        byte[][] board = new byte[rows][cols];
        for (int r = 0; r < rows; r++) {
            JsonNode row = matrix.get(r);
            if (!row.isArray() || row.size() != cols) {
                record.parseError = 1;
                return null;
            }
            for (int c = 0; c < cols; c++) {
                board[r][c] = (byte) (row.get(c).asInt(-1) == 1 ? 1 : 0);
            }
        }

        byte[][] next = new byte[rows][cols];
        for (int i = 0; i < iterations; i++) {
            for (int r = 0; r < rows; r++) {
                byte[] up = board[(r + rows - 1) % rows];
                byte[] mid = board[r];
                byte[] down = board[(r + 1) % rows];
                for (int c = 0; c < cols; c++) {
                    int left = (c + cols - 1) % cols;
                    int right = (c + 1) % cols;
                    int n = up[left] + up[c] + up[right] + mid[left] + mid[right]
                            + down[left] + down[c] + down[right];
                    next[r][c] = (byte) (n == 3 || (n == 2 && mid[c] == 1) ? 1 : 0);
                }
            }
            byte[][] swap = board;
            board = next;
            next = swap;
        }

        ArrayNode result = MAPPER.createArrayNode();
        for (byte[] row : board) {
            ArrayNode resultRow = result.addArray();
            for (byte cell : row) {
                record.ones += cell;
                resultRow.add(cell);
            }
        }
        record.zeros = (long) rows * cols - record.ones;
        return result;
    }
}
