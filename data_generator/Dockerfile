# =============================================================================
# Image des générateurs de données (historique Parquet + simulateur IoT).
# Python 3.10, comme Spark et Airflow (cf. docker/versions.env).
# Responsable : Haitam SALAH-EDDINE
# =============================================================================
ARG GENERATOR_BASE_IMAGE
FROM ${GENERATOR_BASE_IMAGE}

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY modele.py generer_historique.py simulateur_iot.py ./

# Utilisateur non root (moindre privilège). /data est un montage du dossier ./data
RUN useradd --create-home --uid 1000 generateur
USER generateur

# Sortie Python non bufferisée : les logs apparaissent immédiatement
ENV PYTHONUNBUFFERED=1
CMD ["python", "simulateur_iot.py"]
