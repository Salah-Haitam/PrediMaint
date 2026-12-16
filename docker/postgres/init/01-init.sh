#!/bin/bash
# =============================================================================
# Initialisation de l'instance PostgreSQL UNIQUE du projet.
# -----------------------------------------------------------------------------
# Exécuté automatiquement par l'image officielle postgres au PREMIER démarrage
# (volume vide uniquement). Pour le rejouer : make clean puis make up.
#
# Principe de sécurité : une base + un utilisateur par service.
#   - maintenance   -> maintenance_app (base métier, source du CDC)
#   - airflow       -> airflow
#   - mlflow        -> mlflow
#   - superset      -> superset
#   - openmetadata  -> openmetadata
#   + debezium : rôle de RÉPLICATION, lecture seule sur la base maintenance.
# Les mots de passe viennent des variables d'environnement (fichier .env).
# =============================================================================
set -euo pipefail

# Crée un utilisateur et une base dont il est propriétaire.
# Les variables psql (:"u", :'p') évitent les problèmes d'échappement.
creer_base_et_utilisateur() {
  local utilisateur="$1" mot_de_passe="$2" base="$3"
  echo ">> Création de l'utilisateur '${utilisateur}' et de la base '${base}'"
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres \
       -v u="$utilisateur" -v p="$mot_de_passe" -v d="$base" <<'SQL'
CREATE ROLE :"u" LOGIN PASSWORD :'p';
CREATE DATABASE :"d" OWNER :"u";
-- Personne d'autre que le propriétaire ne peut se connecter à la base
REVOKE ALL ON DATABASE :"d" FROM PUBLIC;
SQL
}

creer_base_et_utilisateur maintenance_app "$MAINTENANCE_DB_PASSWORD"  maintenance
creer_base_et_utilisateur airflow         "$AIRFLOW_DB_PASSWORD"      airflow
creer_base_et_utilisateur mlflow          "$MLFLOW_DB_PASSWORD"       mlflow
creer_base_et_utilisateur superset        "$SUPERSET_DB_PASSWORD"     superset
creer_base_et_utilisateur openmetadata    "$OPENMETADATA_DB_PASSWORD" openmetadata

# --- Utilisateur Debezium : réplication logique + lecture seule ---------------
echo ">> Création du rôle de réplication 'debezium'"
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname postgres \
     -v p="$DEBEZIUM_DB_PASSWORD" <<'SQL'
CREATE ROLE debezium LOGIN REPLICATION PASSWORD :'p';
GRANT CONNECT ON DATABASE maintenance TO debezium;
SQL

# Dans la base maintenance : Debezium pourra lire (SELECT) toutes les tables
# que maintenance_app créera plus tard (Phase 1), sans jamais pouvoir écrire.
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname maintenance <<'SQL'
GRANT USAGE ON SCHEMA public TO debezium;
ALTER DEFAULT PRIVILEGES FOR ROLE maintenance_app IN SCHEMA public
  GRANT SELECT ON TABLES TO debezium;
SQL

echo ">> Initialisation PostgreSQL terminée."
