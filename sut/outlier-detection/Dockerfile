FROM flink:2.2.0-scala_2.12

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        python3 \
        python3-dev \
        python3-pip \
        python3-venv \
    && ln -sf /usr/bin/python3 /usr/bin/python \
    && rm -rf /var/lib/apt/lists/*

COPY requirements.txt /tmp/requirements.txt
RUN python3 -m venv /opt/venv \
    && /opt/venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt \
    && cp /opt/flink/opt/flink-python-*.jar /opt/flink/lib/

ARG KAFKA_CONNECTOR_JAR=flink-sql-connector-kafka-5.0.0-2.2.jar

COPY --chown=flink:flink pipeline.py /opt/flink/usrlib/outlier-detection/pipeline.py
COPY --chown=flink:flink processmining/ /opt/flink/usrlib/outlier-detection/processmining/
COPY --chown=flink:flink ${KAFKA_CONNECTOR_JAR} /opt/flink/lib/flink-sql-connector-kafka.jar

ENV PATH="/opt/venv/bin:${PATH}"
ENV PYTHONPATH=/opt/flink/usrlib/outlier-detection

USER flink
