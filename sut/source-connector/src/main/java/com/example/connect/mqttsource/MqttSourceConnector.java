package com.example.connect.mqttsource;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.connector.Task;
import org.apache.kafka.connect.source.SourceConnector;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public final class MqttSourceConnector extends SourceConnector {
    private Map<String, Object> properties;

    @Override
    public void start(Map<String, String> properties) {
        this.properties = MqttSourceConfig.parse(properties);
    }

    @Override
    public Class<? extends Task> taskClass() {
        return MqttSourceTask.class;
    }

    @Override
    public List<Map<String, String>> taskConfigs(int maximumTasks) {
        List<Map<String, String>> taskConfigurations = new ArrayList<>();
        for (int taskNumber = 0; taskNumber < maximumTasks; taskNumber++) {
            Map<String, String> taskConfiguration = new LinkedHashMap<>();
            taskConfiguration.put(
                    MqttSourceConfig.BROKER_URI_CONFIG,
                    (String) properties.get(MqttSourceConfig.BROKER_URI_CONFIG));
            taskConfiguration.put(
                    MqttSourceConfig.MQTT_TOPIC_CONFIG,
                    (String) properties.get(MqttSourceConfig.MQTT_TOPIC_CONFIG));
            taskConfiguration.put(
                    MqttSourceConfig.MQTT_SHARED_SUBSCRIPTION_GROUP_CONFIG,
                    (String) properties.get(MqttSourceConfig.MQTT_SHARED_SUBSCRIPTION_GROUP_CONFIG));
            taskConfiguration.put(
                    MqttSourceConfig.KAFKA_TOPIC_CONFIG,
                    (String) properties.get(MqttSourceConfig.KAFKA_TOPIC_CONFIG));
            taskConfiguration.put(
                    MqttSourceConfig.MQTT_QOS_CONFIG,
                    properties.get(MqttSourceConfig.MQTT_QOS_CONFIG).toString());
            taskConfiguration.put(
                    MqttSourceConfig.MQTT_DROP_RATE_CONFIG,
                    properties.get(MqttSourceConfig.MQTT_DROP_RATE_CONFIG).toString());
            taskConfiguration.put(MqttSourceTask.TASK_ID_CONFIG, Integer.toString(taskNumber));
            taskConfigurations.add(taskConfiguration);
        }
        return taskConfigurations;
    }

    @Override
    public void stop() {
        // No connector-level resources are held.
    }

    @Override
    public ConfigDef config() {
        return MqttSourceConfig.configDef();
    }

    @Override
    public String version() {
        return "1.0.0";
    }
}
