# =============================================================================
# Responsable : Haitam SALAH-EDDINE (avec assistant) — tâche prévue pour Rim ZAKI
# Image Superset du projet :
#   - psycopg2 : métadonnées de Superset dans NOTRE Postgres (base "superset") ;
#   - DuckDB + duckdb-engine : moteur SQL embarqué qui lit les tables Delta de Gold
#     directement sur MinIO (extension "delta"), avec le compte bi_ro en LECTURE SEULE.
#     Pas de serveur de requêtes à faire tourner (Spark Thrift, Trino...) : économie de RAM.
#   - les extensions DuckDB sont téléchargées À LA CONSTRUCTION (aucun accès Internet
#     nécessaire au démarrage).
# Versions : docker/versions.env (SUPERSET_BASE_IMAGE) et docker/superset/requirements.txt.
# =============================================================================
ARG SUPERSET_BASE_IMAGE
FROM ${SUPERSET_BASE_IMAGE}

USER root
COPY superset/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt && rm /tmp/requirements.txt

# Extensions DuckDB (httpfs = S3, delta = format Delta Lake) dans un dossier fixe
ENV DUCKDB_EXTENSIONS=/app/duckdb_extensions
RUN mkdir -p ${DUCKDB_EXTENSIONS} \
    && python -c "import duckdb, os; c = duckdb.connect(config={'extension_directory': os.environ['DUCKDB_EXTENSIONS']}); [c.install_extension(e) for e in ('httpfs', 'delta')]" \
    && chown -R superset ${DUCKDB_EXTENSIONS}

COPY superset/superset_config.py /app/pythonpath/superset_config.py
COPY --chmod=755 superset/demarrer.sh /app/demarrer.sh
USER superset
