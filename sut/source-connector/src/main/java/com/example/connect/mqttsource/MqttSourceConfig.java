package com.example.connect.mqttsource;

import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.common.config.ConfigException;

import java.util.Map;

final class MqttSourceConfig {
    static final String BROKER_URI_CONFIG = "mqtt.broker.uri";
    static final String MQTT_TOPIC_CONFIG = "mqtt.topic";
    static final String MQTT_SHARED_SUBSCRIPTION_GROUP_CONFIG = "mqtt.shared.subscription.group";
    static final String KAFKA_TOPIC_CONFIG = "kafka.topic";
    static final String MQTT_QOS_CONFIG = "mqtt.qos";
    static final String MQTT_DROP_RATE_CONFIG = "mqtt.drop.rate";

    private static final ConfigDef CONFIG_DEF = new ConfigDef()
            .define(BROKER_URI_CONFIG, ConfigDef.Type.STRING, ConfigDef.Importance.HIGH,
                    "MQTT broker URI, for example tcp://mqtt-broker:1883")
            .define(MQTT_TOPIC_CONFIG, ConfigDef.Type.STRING, ConfigDef.Importance.HIGH,
                    "MQTT topic to subscribe to")
            .define(MQTT_SHARED_SUBSCRIPTION_GROUP_CONFIG, ConfigDef.Type.STRING, "mqtt-source",
                    ConfigDef.Importance.HIGH,
                    "Shared subscription group used to distribute MQTT messages across connector tasks")
            .define(KAFKA_TOPIC_CONFIG, ConfigDef.Type.STRING, ConfigDef.Importance.HIGH,
                    "Kafka topic to write received MQTT payloads to")
            .define(MQTT_QOS_CONFIG, ConfigDef.Type.INT, 0, ConfigDef.Range.between(0, 2),
                    ConfigDef.Importance.MEDIUM,
                    "MQTT subscription quality of service; defaults to fire-and-forget QoS 0")
            .define(MQTT_DROP_RATE_CONFIG, ConfigDef.Type.DOUBLE, 0.0, ConfigDef.Range.between(0.0, 1.0),
                    ConfigDef.Importance.MEDIUM,
                    "Fraction of MQTT frames to intentionally drop, between 0.0 and 1.0");

    private MqttSourceConfig() {
    }

    static ConfigDef configDef() {
        return CONFIG_DEF;
    }

    static Map<String, Object> parse(Map<String, ?> properties) {
        Map<String, Object> parsedProperties = CONFIG_DEF.parse(properties);
        requireNonBlank(parsedProperties, BROKER_URI_CONFIG);
        requireNonBlank(parsedProperties, MQTT_TOPIC_CONFIG);
        requireNonBlank(parsedProperties, MQTT_SHARED_SUBSCRIPTION_GROUP_CONFIG);
        requireNonBlank(parsedProperties, KAFKA_TOPIC_CONFIG);
        String sharedSubscriptionGroup = (String) parsedProperties.get(MQTT_SHARED_SUBSCRIPTION_GROUP_CONFIG);
        if (sharedSubscriptionGroup.contains("/") || sharedSubscriptionGroup.contains("+")
                || sharedSubscriptionGroup.contains("#")) {
            throw new ConfigException(MQTT_SHARED_SUBSCRIPTION_GROUP_CONFIG, sharedSubscriptionGroup,
                    "must not contain '/', '+' or '#'");
        }
        return parsedProperties;
    }

    private static void requireNonBlank(Map<String, Object> properties, String name) {
        String value = (String) properties.get(name);
        if (value == null || value.isBlank()) {
            throw new ConfigException(name, value, "must not be blank");
        }
    }
}
