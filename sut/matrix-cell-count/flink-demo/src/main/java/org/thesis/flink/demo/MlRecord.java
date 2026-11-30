package org.thesis.flink.demo;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

/**
 * 0/1 counts for one record: {"seq": 0, "timestamp_ms": ..., "matrix": [[0,1,...], ...]}.
 * Public fields and a no-arg constructor so Flink treats it as a POJO.
 */
public class MlRecord {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    public long zeros;
    public long ones;
    public int parseError;

    public MlRecord() {}

    public static MlRecord fromJson(String line) {
        MlRecord record = new MlRecord();
        try {
            JsonNode matrix = MAPPER.readTree(line).get("matrix");
            if (matrix == null || !matrix.isArray()) {
                record.parseError = 1;
                return record;
            }
            for (JsonNode row : matrix) {
                for (JsonNode cell : row) {
                    int value = cell.asInt(-1);
                    if (value == 0) record.zeros++;
                    else if (value == 1) record.ones++;
                }
            }
        } catch (Exception e) {
            // Not logged: at load-test rates a malformed stream floods the logs;
            // the malformed_records counter carries the signal.
            record.parseError = 1;
        }
        return record;
    }
}
