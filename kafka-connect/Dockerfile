FROM confluentinc/cp-kafka-connect:7.4.0

# Install Debezium PostgreSQL connector
RUN confluent-hub install --no-prompt debezium/debezium-connector-postgresql:latest

# Install Tabular Iceberg Kafka Connect Sink (which bundles the Apache Iceberg sink)
# If this fails, we will manually download the jar from Maven
RUN confluent-hub install --no-prompt tabular/iceberg-kafka-connect:latest || \
    (mkdir -p /usr/share/confluent-hub-components/iceberg-kafka-connect && \
     curl -s -L -o /usr/share/confluent-hub-components/iceberg-kafka-connect/iceberg-kafka-connect.jar \
     "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-kafka-connect/1.4.2/iceberg-kafka-connect-1.4.2.jar")
