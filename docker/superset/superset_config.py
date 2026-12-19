"""
Configuration de Superset (chargée au démarrage : /app/pythonpath/superset_config.py).

- Métadonnées (utilisateurs, tableaux de bord, graphiques) dans NOTRE Postgres, base "superset".
- Les données métier viennent de Gold, lu par DuckDB (extension delta) sur MinIO avec le compte
  bi_ro : LECTURE SEULE, et seulement sur le bucket gold (politique MinIO, CONTEXTE_PROJET.md §7).
  Les identifiants bi_ro ne sont PAS stockés dans Superset : ils sont lus dans l'environnement
  (.env) à chaque ouverture de connexion DuckDB (écouteur SQLAlchemy ci-dessous).
- Pas de Redis ni de Celery : cache en mémoire (SimpleCache), requêtes synchrones.

Responsable : Haitam SALAH-EDDINE (avec assistant) — tâche prévue pour Rim ZAKI.
"""
import os

from sqlalchemy import event
from sqlalchemy.engine import Engine

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = (
    f"postgresql+psycopg2://superset:{os.environ['SUPERSET_DB_PASSWORD']}@postgres:5432/superset"
)

# Cache en mémoire du processus (pas de Redis : économie de RAM)
CACHE_CONFIG = {"CACHE_TYPE": "SimpleCache", "CACHE_DEFAULT_TIMEOUT": 300}
DATA_CACHE_CONFIG = CACHE_CONFIG
FILTER_STATE_CACHE_CONFIG = CACHE_CONFIG
EXPLORE_FORM_DATA_CACHE_CONFIG = CACHE_CONFIG

ROW_LIMIT = 50000
SQLLAB_TIMEOUT = 120
SUPERSET_WEBSERVER_TIMEOUT = 120
# Accès uniquement en local (127.0.0.1) : pas de HTTPS forcé
TALISMAN_ENABLED = False
WTF_CSRF_ENABLED = True
FEATURE_FLAGS = {"DASHBOARD_RBAC": True}
# Les rôles « Gamma » (lecture) ne voient que ce qui leur est donné explicitement
PUBLIC_ROLE_LIKE = None

DUCKDB_EXTENSIONS = os.environ.get("DUCKDB_EXTENSIONS", "/app/duckdb_extensions")


@event.listens_for(Engine, "connect")
def configurer_duckdb(connexion_dbapi, _enregistrement):
    """À chaque nouvelle connexion DuckDB : extensions + accès S3 à MinIO avec le compte bi_ro."""
    if not type(connexion_dbapi).__module__.startswith("duckdb"):
        return    # connexion Postgres (métadonnées) : rien à faire
    connexion_dbapi.execute(f"SET extension_directory = '{DUCKDB_EXTENSIONS}'")
    connexion_dbapi.execute("LOAD httpfs")
    connexion_dbapi.execute("LOAD delta")
    connexion_dbapi.execute(
        "CREATE OR REPLACE SECRET minio_gold (TYPE S3, KEY_ID ?, SECRET ?, ENDPOINT 'minio:9000', "
        "URL_STYLE 'path', USE_SSL false, REGION 'us-east-1')".replace("?", "'{}'").format(
            os.environ["BI_RO_ACCESS_KEY"].replace("'", ""), os.environ["BI_RO_SECRET_KEY"].replace("'", "")))
