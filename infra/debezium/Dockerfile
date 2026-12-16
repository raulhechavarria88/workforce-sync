# Kafka Connect with the Debezium Postgres connector, built on the official Apache Kafka image so it
# matches the broker version and only needs Docker Hub and Maven Central.
ARG KAFKA_VERSION=4.1.0
FROM apache/kafka:${KAFKA_VERSION}

ARG DEBEZIUM_VERSION=3.7.1.Final
USER root
ADD https://repo1.maven.org/maven2/io/debezium/debezium-connector-postgres/${DEBEZIUM_VERSION}/debezium-connector-postgres-${DEBEZIUM_VERSION}-plugin.tar.gz /tmp/debezium.tar.gz
RUN mkdir -p /opt/connect-plugins \
    && tar -xzf /tmp/debezium.tar.gz -C /opt/connect-plugins \
    && rm /tmp/debezium.tar.gz \
    && chown -R appuser:appuser /opt/connect-plugins
COPY connect-entrypoint.sh /opt/connect-entrypoint.sh
RUN chmod 755 /opt/connect-entrypoint.sh
USER appuser

EXPOSE 8083
ENTRYPOINT ["/opt/connect-entrypoint.sh"]
