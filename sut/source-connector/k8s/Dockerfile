FROM quay.io/strimzi/kafka:1.3.0-kafka-4.2.1

USER root
RUN mkdir -p /opt/kafka/plugins/source-connector
COPY target/source-connector-1.0.0-SNAPSHOT.jar /opt/kafka/plugins/source-connector/
RUN chown -R 1001:0 /opt/kafka/plugins/source-connector
USER 1001
