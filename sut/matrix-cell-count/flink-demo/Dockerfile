# Stock Flink image already ships the Prometheus reporter; only the job jar is added.
ARG FLINK_VERSION=2.2
FROM flink:${FLINK_VERSION}

COPY flink-demo/target/flink-demo.jar /opt/flink/usrlib/flink-demo.jar
