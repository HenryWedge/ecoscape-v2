package com.example.connect.filesource;

import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.errors.ConnectException;
import org.apache.kafka.connect.source.SourceRecord;
import org.apache.kafka.connect.source.SourceTask;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

public final class FileSourceTask extends SourceTask {
    private static final String FILE_PARTITION_KEY = "file";
    private static final String POSITION_OFFSET_KEY = "position";

    private RandomAccessFile inputFile;
    private Map<String, ?> sourcePartition;
    private String topic;

    @Override
    public void start(Map<String, String> properties) {
        Map<String, Object> parsedProperties = FileSourceConfig.parse(properties);
        Path filePath = Path.of((String) parsedProperties.get(FileSourceConfig.FILE_CONFIG))
                .toAbsolutePath()
                .normalize();
        topic = (String) parsedProperties.get(FileSourceConfig.TOPIC_CONFIG);
        sourcePartition = Map.of(FILE_PARTITION_KEY, filePath.toString());

        try {
            inputFile = new RandomAccessFile(filePath.toFile(), "r");
            Map<String, ?> savedOffset = context.offsetStorageReader().offset(sourcePartition);
            if (savedOffset != null) {
                Object savedPosition = savedOffset.get(POSITION_OFFSET_KEY);
                if (!(savedPosition instanceof Number)) {
                    throw new ConnectException("Saved file offset does not contain a numeric position");
                }
                inputFile.seek(((Number) savedPosition).longValue());
            }
        } catch (IOException exception) {
            closeInputFile();
            throw new ConnectException("Unable to open or seek input file " + filePath, exception);
        }
    }

    @Override
    public List<SourceRecord> poll() throws InterruptedException {
        if (inputFile == null) {
            return List.of();
        }

        try {
            long lineStartPosition = inputFile.getFilePointer();
            ByteArrayOutputStream lineBytes = new ByteArrayOutputStream();
            int nextByte;
            while ((nextByte = inputFile.read()) != -1 && nextByte != '\n') {
                lineBytes.write(nextByte);
            }

            if (nextByte == -1) {
                if (lineBytes.size() > 0) {
                    inputFile.seek(lineStartPosition);
                }
                Thread.sleep(1000);
                return List.of();
            }

            byte[] bytes = lineBytes.toByteArray();
            int contentLength = bytes.length;
            if (contentLength > 0 && bytes[contentLength - 1] == '\r') {
                contentLength--;
            }
            String line = new String(bytes, 0, contentLength, StandardCharsets.UTF_8);
            Map<String, Long> sourceOffset = Map.of(POSITION_OFFSET_KEY, inputFile.getFilePointer());
            return List.of(new SourceRecord(
                    sourcePartition,
                    sourceOffset,
                    topic,
                    Schema.STRING_SCHEMA,
                    line));
        } catch (IOException exception) {
            throw new ConnectException("Unable to read input file", exception);
        }
    }

    @Override
    public void stop() {
        closeInputFile();
    }

    @Override
    public String version() {
        return "1.0.0";
    }

    private void closeInputFile() {
        if (inputFile != null) {
            try {
                inputFile.close();
            } catch (IOException exception) {
                throw new ConnectException("Unable to close input file", exception);
            } finally {
                inputFile = null;
            }
        }
    }
}
