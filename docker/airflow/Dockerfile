# =============================================================================
# Responsable : Haitam SALAH-EDDINE
# Image Airflow du projet (option A, CONTEXTE_PROJET.md §8) :
#   Airflow 2.10 (Python 3.10) + Java 17 + pyspark 3.5.10 + les MÊMES jars que
#   l'image Spark. Les tâches du DAG lancent leurs jobs avec spark-submit vers
#   spark://spark-master:7077 ; le driver du job tourne dans ce conteneur.
#
# Les dépendances des jobs Spark (pyspark, Great Expectations, MLflow...) sont
# installées dans un environnement virtuel SÉPARÉ (/opt/venv-spark) : elles ne
# peuvent pas casser les dépendances d'Airflow, et inversement.
# Toutes les versions viennent de docker/versions.env (build args). Contexte de
# construction : docker/ (pour réutiliser spark/requirements.txt et spark-defaults.conf).
# =============================================================================
ARG AIRFLOW_BASE_IMAGE
FROM ${AIRFLOW_BASE_IMAGE}

ARG SPARK_VERSION
ARG SCALA_BINARY
ARG DELTA_VERSION
ARG HADOOP_AWS_VERSION
ARG AWS_SDK_BUNDLE_VERSION
ARG KAFKA_CLIENTS_VERSION
ARG COMMONS_POOL2_VERSION

USER root
# Java 17 (même version que l'image Spark) : nécessaire au driver Spark
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && apt-get clean && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

# Environnement Python des jobs Spark (même Python 3.10 que les executors)
ENV VENV_SPARK=/opt/venv-spark
ENV SPARK_HOME=/opt/venv-spark/lib/python3.10/site-packages/pyspark
COPY spark/requirements.txt /tmp/spark-requirements.txt
RUN python -m venv ${VENV_SPARK} \
    && ${VENV_SPARK}/bin/pip install --no-cache-dir "pyspark==${SPARK_VERSION}" \
    && ${VENV_SPARK}/bin/pip install --no-cache-dir --no-deps "delta-spark==${DELTA_VERSION}" \
    && ${VENV_SPARK}/bin/pip install --no-cache-dir -r /tmp/spark-requirements.txt \
    && rm /tmp/spark-requirements.txt

# Mêmes jars que docker/spark/Dockerfile, dans le dossier jars de pyspark
RUN set -eux; \
    cd ${SPARK_HOME}/jars; \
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

# Même configuration Spark que les autres applications (S3A, Delta, mémoire, cœurs)
COPY spark/spark-defaults.conf ${SPARK_HOME}/conf/spark-defaults.conf

# Script de démarrage : migration de la base, compte admin, scheduler + webserver
COPY --chmod=755 airflow/demarrer.sh /opt/airflow/demarrer.sh

USER airflow
