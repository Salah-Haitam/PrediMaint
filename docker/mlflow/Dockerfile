# =============================================================================
# Responsable : Haitam SALAH-EDDINE (avec assistant)
# Serveur MLflow (suivi des expériences + Model Registry).
#   - métadonnées (runs, paramètres, métriques, registre) : base PostgreSQL "mlflow"
#   - artefacts (modèles, matrices de confusion...) : bucket MinIO "mlflow",
#     servis PAR le serveur (--serve-artifacts) : les clients n'ont pas besoin
#     d'identifiants S3, seul le serveur a le compte mlflow_rw.
# Versions figées : docker/versions.env (base) et requirements.txt (paquets).
# =============================================================================
ARG MLFLOW_BASE_IMAGE
FROM ${MLFLOW_BASE_IMAGE}

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt && rm /tmp/requirements.txt \
    && useradd --create-home --uid 1000 mlflow

USER mlflow
WORKDIR /home/mlflow
EXPOSE 5000
