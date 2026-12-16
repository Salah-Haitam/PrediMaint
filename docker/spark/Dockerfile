# =============================================================================
# Image Spark du projet : image officielle Apache Spark + jars nécessaires.
#   - Delta Lake        : format des tables Bronze / Silver / Gold
#   - hadoop-aws + SDK  : accès S3A à MinIO
#   - spark-sql-kafka   : lecture des topics Kafka en Structured Streaming
# Toutes les versions viennent de docker/versions.env (build args).
# =============================================================================
ARG SPARK_BASE_IMAGE
FROM ${SPARK_BASE_IMAGE}

ARG SPARK_VERSION
ARG SCALA_BINARY
ARG DELTA_VERSION
ARG HADOOP_AWS_VERSION
ARG AWS_SDK_BUNDLE_VERSION
ARG KAFKA_CLIENTS_VERSION
ARG COMMONS_POOL2_VERSION

# L'image de base tourne avec l'utilisateur "spark" : on passe root le temps
# d'installer les jars, puis on revient à "spark" (principe du moindre privilège).
USER root

# Téléchargement des jars depuis Maven Central directement dans /opt/spark/jars
# (ils sont donc sur le classpath du driver ET des executors, sans --packages).
RUN set -eux; \
    cd /opt/spark/jars; \
    M=https://repo1.maven.org/maven2; \
    curl -fsSLO "$M/io/delta/delta-spark_${SCALA_BINARY}/${DELTA_VERSION}/delta-spark_${SCALA_BINARY}-${DELTA_VERSION}.jar"; \
    curl -fsSLO "$M/io/delta/delta-storage/${DELTA_VERSION}/delta-storage-${DELTA_VERSION}.jar"; \
    curl -fsSLO "$M/org/apache/hadoop/hadoop-aws/${HADOOP_AWS_VERSION}/hadoop-aws-${HADOOP_AWS_VERSION}.jar"; \
    curl -fsSLO "$M/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_BUNDLE_VERSION}/aws-java-sdk-bundle-${AWS_SDK_BUNDLE_VERSION}.jar"; \
    curl -fsSLO "$M/org/apache/spark/spark-sql-kafka-0-10_${SCALA_BINARY}/${SPARK_VERSION}/spark-sql-kafka-0-10_${SCALA_BINARY}-${SPARK_VERSION}.jar"; \
    curl -fsSLO "$M/org/apache/spark/spark-token-provider-kafka-0-10_${SCALA_BINARY}/${SPARK_VERSION}/spark-token-provider-kafka-0-10_${SCALA_BINARY}-${SPARK_VERSION}.jar"; \
    curl -fsSLO "$M/org/apache/kafka/kafka-clients/${KAFKA_CLIENTS_VERSION}/kafka-clients-${KAFKA_CLIENTS_VERSION}.jar"; \
    curl -fsSLO "$M/org/apache/commons/commons-pool2/${COMMONS_POOL2_VERSION}/commons-pool2-${COMMONS_POOL2_VERSION}.jar"; \
    chmod 644 ./*.jar

# API Python de Delta (DeltaTable...). --no-deps : pyspark est déjà fourni par l'image.
RUN pip3 install --no-cache-dir --no-deps "delta-spark==${DELTA_VERSION}"

# Great Expectations (contrôles qualité à l'entrée de Silver) + numpy/pandas,
# versions figées dans requirements.txt (réutilisé par l'image Airflow).
COPY requirements.txt /tmp/requirements.txt
RUN pip3 install --no-cache-dir -r /tmp/requirements.txt && rm /tmp/requirements.txt

# Configuration par défaut de toutes les applications Spark (S3A, Delta, mémoire, cœurs)
COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf

USER spark
