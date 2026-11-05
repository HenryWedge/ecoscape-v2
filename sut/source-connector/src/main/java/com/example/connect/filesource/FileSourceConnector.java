package com.example.connect.filesource;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.source.SourceConnector;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

public final class FileSourceConnector extends SourceConnector {
    private Map<String, Object> properties;

    @Override
    public void start(Map<String, String> properties) {
        this.properties = FileSourceConfig.parse(properties);
    }

    @Override
    public Class<? extends Task> taskClass() {
        return FileSourceTask.class;
    }

    @Override
    public List<Map<String, String>> taskConfigs(int maximumTasks) {
        List<Map<String, String>> taskConfigurations = new ArrayList<>();
        if (maximumTasks > 0) {
            taskConfigurations.add(Map.of(
                    FileSourceConfig.FILE_CONFIG, (String) properties.get(FileSourceConfig.FILE_CONFIG),
                    FileSourceConfig.TOPIC_CONFIG, (String) properties.get(FileSourceConfig.TOPIC_CONFIG)));
        }
        return taskConfigurations;
    }

    @Override
    public void stop() {
        // No connector-level resources are held.
    }

    @Override
    public ConfigDef config() {
        return FileSourceConfig.configDef();
    }

    @Override
    public String version() {
        return "1.0.0";
    }
}
