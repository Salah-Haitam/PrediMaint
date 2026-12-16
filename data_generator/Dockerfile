# =============================================================================
# Image des générateurs de données (historique Parquet, simulateur IoT)
# et des services de la base maintenance (chargement, pannes live, CDC).
# Python 3.10, comme Spark et Airflow (cf. docker/versions.env).
# Responsable : Haitam SALAH-EDDINE
# =============================================================================
ARG GENERATOR_BASE_IMAGE
FROM ${GENERATOR_BASE_IMAGE}

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Tous les scripts Python et le schéma SQL de la base maintenance
COPY *.py *.sql ./

# Utilisateur non root (moindre privilège). /data est un montage du dossier ./data
RUN useradd --create-home --uid 1000 generateur
USER generateur

# Sortie Python non bufferisée : les logs apparaissent immédiatement
ENV PYTHONUNBUFFERED=1
CMD ["python", "simulateur_iot.py"]
