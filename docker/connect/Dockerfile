# Kafka Connect com Debezium 3.x, conversor Avro (Schema Registry do Redpanda) e exportador de
# métricas JMX para o Prometheus. A imagem do Debezium não traz o conversor Avro.
FROM quay.io/debezium/connect:3.1.3.Final

ARG AVRO_CONVERTER_VERSION=7.9.2
ARG JMX_EXPORTER_VERSION=1.0.1

# O CI deixa o `avro.zip` ao lado deste arquivo, vindo do cache: o site da Confluent sai do ar às vezes.
# O `jmx-exporter.yml` vai junto porque o COPY precisa achar ao menos um arquivo.
COPY jmx-exporter.yml avro.zip* /tmp/plugin/

RUN cd /tmp \
    && if [ -f plugin/avro.zip ]; then cp plugin/avro.zip avro.zip; else \
        curl -fsSL --retry 5 --retry-all-errors --retry-delay 10 -o avro.zip "https://hub-downloads.confluent.io/api/plugins/confluentinc/kafka-connect-avro-converter/versions/${AVRO_CONVERTER_VERSION}/confluentinc-kafka-connect-avro-converter-${AVRO_CONVERTER_VERSION}.zip"; fi \
    && unzip -q avro.zip \
    && mkdir -p /kafka/connect/avro-converter \
    && cp confluentinc-kafka-connect-avro-converter-${AVRO_CONVERTER_VERSION}/lib/*.jar /kafka/connect/avro-converter/ \
    && rm -rf /tmp/avro.zip /tmp/confluentinc-* \
    && mkdir -p /kafka/jmx \
    && curl -fsSL --retry 5 --retry-all-errors --retry-delay 10 -o /kafka/jmx/jmx_prometheus_javaagent.jar "https://repo1.maven.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/${JMX_EXPORTER_VERSION}/jmx_prometheus_javaagent-${JMX_EXPORTER_VERSION}.jar"

COPY jmx-exporter.yml /kafka/jmx/config.yml
