package com.example.connect.filesource;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;

import java.util.Map;

final class FileSourceConfig {
    static final String FILE_CONFIG = "file";
    static final String TOPIC_CONFIG = "topic";

    private static final ConfigDef CONFIG_DEF = new ConfigDef()
            .define(FILE_CONFIG, ConfigDef.Type.STRING, ConfigDef.Importance.HIGH,
                    "Path to the UTF-8 text file to read")
            .define(TOPIC_CONFIG, ConfigDef.Type.STRING, ConfigDef.Importance.HIGH,
                    "Kafka topic to write each line to");

    private FileSourceConfig() {
    }

    static ConfigDef configDef() {
        return CONFIG_DEF;
    }

    static Map<String, Object> parse(Map<String, ?> properties) {
        Map<String, Object> parsed = CONFIG_DEF.parse(properties);
        requireNonBlank(parsed, FILE_CONFIG);
        requireNonBlank(parsed, TOPIC_CONFIG);
        return parsed;
    }

    private static void requireNonBlank(Map<String, Object> properties, String name) {
        String value = (String) properties.get(name);
        if (value == null || value.isBlank()) {
            throw new ConfigException(name, value, "must not be blank");
        }
    }
}
