"""
Démo OpenMetadata (make demo-governance) : catalogue du lakehouse PrediMaint.

  1. connexion admin (le mot de passe par défaut est remplacé par OPENMETADATA_ADMIN_PASSWORD) ;
  2. ingestion des métadonnées avec les connecteurs officiels :
       - Delta Lake NATIF (configuration « storage » S3 sur MinIO, lecture du _delta_log par delta-rs)
         -> service lakehouse_predimaint, un schéma par bucket (bronze, silver, gold, quarantine) ;
       - PostgreSQL -> service maintenance_postgres (base source, colonnes personnelles en clair) ;
  3. par l'API REST :
       - tags PII (classification PII livrée avec OpenMetadata) sur les colonnes personnelles ;
       - glossaire PrediMaint (MTBF, MTTR, disponibilité...) relié aux colonnes des KPI Gold ;
       - descriptions et équipes propriétaires des tables ;
       - lignage source -> Bronze -> Silver -> Gold (avec lignage de colonne pour la pseudonymisation).

Idempotent : relançable (PUT = créer ou mettre à jour).
Responsable : Haitam SALAH-EDDINE (avec assistant).
"""
from __future__ import annotations

import base64
import os
import sys

import requests

OM = os.environ.get("OM_URL", "http://openmetadata-server:8585/api")
ADMIN = os.environ.get("OM_ADMIN_EMAIL", "admin@predimaint.local")
MDP = os.environ["OPENMETADATA_ADMIN_PASSWORD"]
LAKE = "lakehouse_predimaint"          # service Delta Lake
PG = "maintenance_postgres"            # service PostgreSQL
session = requests.Session()


# --------------------------------------------------------------------------- outils
def appel(methode: str, chemin: str, corps=None, patch: bool = False, ok404: bool = False):
    entetes = {"Content-Type": "application/json-patch+json" if patch else "application/json"}
    r = session.request(methode, OM + chemin, json=corps, headers=entetes, timeout=60)
    if ok404 and r.status_code == 404:
        return None
    if r.status_code >= 400:
        raise RuntimeError(f"{methode} {chemin} -> HTTP {r.status_code} : {r.text[:300]}")
    try:
        return r.json() if r.text else {}
    except ValueError:              # certaines réponses sont du texte simple (ex. changePassword)
        return {"texte": r.text}


def connexion() -> None:
    """Connexion admin ; au premier lancement, remplace le mot de passe par défaut d'OpenMetadata."""
    def login(mdp: str):
        return session.post(f"{OM}/v1/users/login", timeout=30,
                            json={"email": ADMIN, "password": base64.b64encode(mdp.encode()).decode()})
    r = login(MDP)
    if r.status_code != 200:
        r = login("admin")                                     # mot de passe par défaut (1er lancement)
        if r.status_code != 200:
            sys.exit(f"connexion admin impossible : HTTP {r.status_code}")
        session.headers["Authorization"] = f"Bearer {r.json()['accessToken']}"
        appel("PUT", "/v1/users/changePassword", {"username": "admin", "oldPassword": "admin",
              "newPassword": MDP, "confirmPassword": MDP, "requestType": "SELF"})
        print("[om] mot de passe par défaut de l'admin remplacé (OPENMETADATA_ADMIN_PASSWORD)")
        r = login(MDP)
    session.headers["Authorization"] = f"Bearer {r.json()['accessToken']}"
    print(f"[om] connecté en {ADMIN}")


def jeton_bot() -> str:
    """Jeton JWT du compte de service ingestion-bot (créé par OpenMetadata)."""
    bot = appel("GET", "/v1/bots/name/ingestion-bot")
    return appel("GET", f"/v1/users/auth-mechanism/{bot['botUser']['id']}")["config"]["JWTToken"]


def table(fqn: str) -> dict:
    return appel("GET", f"/v1/tables/name/{fqn}?fields=columns,tags,owners")


# --------------------------------------------------------------------------- 2. ingestion
def ingerer() -> None:
    from metadata.ingestion.source.database.deltalake.clients import s3 as client_s3
    from metadata.utils.datalake.datalake_utils import ParquetDataFrameColumnParser
    from metadata.workflow.metadata import MetadataWorkflow

    # Le client Delta « storage » lit TOUTE la table (to_pandas) juste pour connaître ses colonnes :
    # impossible pour capteurs_history (6,4 M de lignes) dans 1 Go. On lui donne le SCHÉMA Delta
    # (table Arrow vide) : mêmes colonnes, mêmes types, aucune donnée lue.
    def colonnes_depuis_schema(self, table_delta):
        parseur = ParquetDataFrameColumnParser.__new__(ParquetDataFrameColumnParser)
        ParquetDataFrameColumnParser.__init__(parseur, __import__("pandas").DataFrame())
        parseur._arrow_table = table_delta.schema().to_pyarrow().empty_table()
        return parseur.get_columns()
    client_s3.DeltalakeS3Client._get_columns = colonnes_depuis_schema

    serveur = {"hostPort": OM, "authProvider": "openmetadata",
               "securityConfig": {"jwtToken": jeton_bot()}}
    sources = [
        {"type": "deltalake", "serviceName": LAKE,
         "serviceConnection": {"config": {"type": "DeltaLake", "configSource": {
             "connection": {"securityConfig": {
                 "awsAccessKeyId": os.environ["MINIO_SPARK_RW_USER"],
                 "awsSecretAccessKey": os.environ["MINIO_SPARK_RW_PASSWORD"],
                 "awsRegion": "us-east-1", "endPointURL": "http://minio:9000"}},
             "prefix": ""}}},
         "sourceConfig": {"config": {"type": "DatabaseMetadata",
                                     "schemaFilterPattern": {"includes": ["^(bronze|silver|gold|quarantine)$"]},
                                     "tableFilterPattern": {"excludes": ["^delta_test$"]}}}},   # exclut bronze/_smoke (test Phase 0)
        {"type": "postgres", "serviceName": PG,
         "serviceConnection": {"config": {"type": "Postgres", "hostPort": "postgres:5432",
                                          "username": "maintenance_app", "database": "maintenance",
                                          "authType": {"password": os.environ["MAINTENANCE_DB_PASSWORD"]}}},
         "sourceConfig": {"config": {"type": "DatabaseMetadata",
                                     "schemaFilterPattern": {"includes": ["^public$"]},
                                     "includeViews": False}}},
    ]
    for source in sources:
        print(f"[om] ingestion {source['serviceName']} ({source['type']})")
        wf = MetadataWorkflow.create({"source": source, "sink": {"type": "metadata-rest", "config": {}},
                                      "workflowConfig": {"loggerLevel": "WARN",
                                                         "openMetadataServerConfig": serveur}})
        wf.execute()
        wf.raise_from_status()
        wf.stop()


# --------------------------------------------------------------------------- 3. enrichissement
def poser_tags(fqn: str, tags_par_colonne: dict[str, list[tuple[str, str]]]) -> None:
    """tags_par_colonne : colonne -> [(tagFQN, source)] avec source = Classification ou Glossary."""
    t = table(fqn)
    ops = []
    for i, col in enumerate(t["columns"]):
        voulus = tags_par_colonne.get(col["name"], [])
        existants = {x["tagFQN"] for x in col.get("tags", [])}
        nouveaux = [{"tagFQN": tag, "source": src, "labelType": "Manual", "state": "Confirmed"}
                    for tag, src in voulus if tag not in existants]
        if nouveaux:
            ops.append({"op": "add", "path": f"/columns/{i}/tags",
                        "value": col.get("tags", []) + nouveaux})
    if ops:
        appel("PATCH", f"/v1/tables/{t['id']}", ops, patch=True)
    print(f"[om] tags {fqn} : {sum(len(v) for v in tags_par_colonne.values())} posé(s)")


def decrire(fqn: str, description: str, equipe_id: str) -> None:
    t = table(fqn)
    appel("PATCH", f"/v1/tables/{t['id']}", [
        {"op": "add", "path": "/description", "value": description},
        {"op": "add", "path": "/owners", "value": [{"id": equipe_id, "type": "team"}]},
    ], patch=True)


def lignage(de: str, vers: str, description: str, colonnes: list[tuple[str, str]] = ()) -> None:
    a, b = table(de), table(vers)
    details = {"description": description, "source": "Manual"}
    if colonnes:
        details["columnsLineage"] = [{"fromColumns": [f"{de}.{c1}"], "toColumn": f"{vers}.{c2}"}
                                     for c1, c2 in colonnes]
    appel("PUT", "/v1/lineage", {"edge": {"fromEntity": {"id": a["id"], "type": "table"},
                                          "toEntity": {"id": b["id"], "type": "table"},
                                          "lineageDetails": details}})


def enrichir() -> None:
    lk = lambda schema, nom: f"{LAKE}.default.{schema}.{nom}"      # noqa: E731
    pg = lambda nom: f"{PG}.maintenance.public.{nom}"             # noqa: E731

    # --- Équipes propriétaires (répartition du trinôme, CONTEXTE_PROJET.md §10) ---
    equipes = {}
    for nom, affichage in [("equipe_ingestion", "Ingestion, lakehouse et qualité (Rim ZAKI)"),
                           ("equipe_analytics_ml", "Analytics et ML (Chouaib IKTACHE)"),
                           ("equipe_gouvernance", "Orchestration, visualisation, gouvernance (Haitam SALAH-EDDINE)")]:
        equipes[nom] = appel("PUT", "/v1/teams", {"name": nom, "displayName": affichage,
                                                   "teamType": "Group"})["id"]
    print(f"[om] équipes : {', '.join(equipes)}")

    # --- Glossaire ---
    appel("PUT", "/v1/glossaries", {"name": "PrediMaint", "displayName": "Glossaire PrediMaint",
                                     "description": "Indicateurs de maintenance et vocabulaire du projet."})
    termes = {
        "MTBF": "Mean Time Between Failures : temps de fonctionnement moyen entre deux pannes "
                "= (heures observées − heures d'arrêt) / nombre de pannes.",
        "MTTR": "Mean Time To Repair : temps moyen de réparation = heures d'arrêt / nombre de pannes.",
        "Disponibilite": "Part du temps où la machine fonctionne = 1 − heures d'arrêt / heures observées.",
        "TauxDePannes": "Nombre de pannes par mois d'observation.",
        "Panne24h": "Label du modèle ML : une panne corrective survient dans les 24 h qui suivent l'instant t0.",
        "Pseudonymisation": "Remplacement d'un identifiant par un hash HMAC-SHA256 salé (PII_SALT) : "
                            "la personne n'est plus identifiable sans le sel.",
    }
    for nom, desc in termes.items():
        appel("PUT", "/v1/glossaryTerms", {"glossary": "PrediMaint", "name": nom, "description": desc})
    print(f"[om] glossaire PrediMaint : {len(termes)} termes")

    # --- Tags PII et termes du glossaire sur les colonnes ---
    sensible, non_sensible = ("PII.Sensitive", "Classification"), ("PII.NonSensitive", "Classification")
    g = lambda terme: (f"PrediMaint.{terme}", "Glossary")          # noqa: E731
    poser_tags(pg("techniciens"), {"matricule": [sensible], "nom": [sensible], "prenom": [sensible],
                                   "email": [sensible]})
    poser_tags(lk("bronze", "cdc_techniciens"), {"valeur_brute": [sensible]})
    poser_tags(lk("silver", "techniciens"), {"matricule_hash": [non_sensible, g("Pseudonymisation")]})
    poser_tags(lk("gold", "dim_technicien"), {"matricule_hash": [non_sensible, g("Pseudonymisation")]})
    for kpi in ("kpi_machine", "kpi_rollup"):
        poser_tags(lk("gold", kpi), {"mtbf_h": [g("MTBF")], "mttr_h": [g("MTTR")],
                                     "disponibilite": [g("Disponibilite")],
                                     "pannes_par_mois": [g("TauxDePannes")]})
    poser_tags(lk("gold", "features_ml"), {"label": [g("Panne24h")]})

    # --- Descriptions et propriétaires ---
    ING, ML, GOV = equipes["equipe_ingestion"], equipes["equipe_analytics_ml"], equipes["equipe_gouvernance"]
    descriptions = [
        (pg("techniciens"), "Source opérationnelle : techniciens de maintenance. **Données personnelles en clair** "
                            "(matricule, nom, prénom, email), capturées en CDC par Debezium.", ING),
        (pg("interventions"), "Source opérationnelle : interventions correctives et préventives.", ING),
        (pg("droits_oubli"), "Registre des effacements RGPD (identifiant + date, sans donnée personnelle). "
                             "Hors publication Debezium.", GOV),
        (lk("bronze", "capteurs_history"), "Bronze : historique capteurs rejoué depuis Kafka "
                                           "(iot.sensors.history), brut et sans perte.", ING),
        (lk("bronze", "capteurs_raw"), "Bronze : flux capteurs live (iot.sensors.raw), brut.", ING),
        (lk("bronze", "cdc_techniciens"), "Bronze : événements CDC bruts des techniciens. **PII en clair** : "
                                          "bucket accessible au seul compte spark_rw.", ING),
        (lk("bronze", "cdc_interventions"), "Bronze : événements CDC bruts des interventions.", ING),
        (lk("silver", "capteurs"), "Silver : relevés typés, dédupliqués, validés par Great Expectations "
                                   "(rejets en quarantaine).", ING),
        (lk("silver", "techniciens"), "Silver : techniciens pseudonymisés (matricule_hash), email, nom et "
                                      "prénom supprimés.", ING),
        (lk("silver", "interventions"), "Silver : dernier état de chaque intervention, contrôlé par GE.", ING),
        (lk("quarantine", "capteurs"), "Quarantaine : relevés rejetés à l'entrée de Silver, avec raison_rejet.", ING),
        (lk("gold", "dim_technicien"), "Gold : dimension technicien du cube (pseudonymisée).", ML),
        (lk("gold", "fait_interventions"), "Gold : fait du cube, une ligne par intervention (coûts, durée).", ML),
        (lk("gold", "kpi_machine"), "Gold : KPI par machine (MTBF, MTTR, disponibilité, coûts).", ML),
        (lk("gold", "kpi_rollup"), "Gold : KPI agrégés par ROLLUP(site, ligne, machine).", ML),
        (lk("gold", "cube_pannes"), "Gold : CUBE(site, type_machine, type_panne, mois).", ML),
        (lk("gold", "mesures_horaires"), "Gold : agrégats horaires des capteurs (watermark 10 min sur le live).", ML),
        (lk("gold", "features_ml"), "Gold : features ML (fenêtres glissantes, lags, z-score) et label Panne24h.", ML),
        (lk("gold", "predictions"), "Gold : probabilités de panne à 24 h du modèle champion (MLflow).", ML),
    ]
    for fqn, desc, equipe in descriptions:
        decrire(fqn, desc, equipe)
    print(f"[om] descriptions et propriétaires : {len(descriptions)} tables")

    # --- Lignage source -> Bronze -> Silver -> Gold ---
    aretes = [
        (pg("techniciens"), lk("bronze", "cdc_techniciens"), "Debezium (CDC) -> Kafka -> Bronze", []),
        (lk("bronze", "cdc_techniciens"), lk("silver", "techniciens"),
         "silver/cdc.py : dernier état par clé + pseudonymisation HMAC", [("valeur_brute", "matricule_hash")]),
        (lk("silver", "techniciens"), lk("gold", "dim_technicien"), "gold/cube.py",
         [("matricule_hash", "matricule_hash")]),
        (pg("interventions"), lk("bronze", "cdc_interventions"), "Debezium (CDC) -> Kafka -> Bronze", []),
        (lk("bronze", "cdc_interventions"), lk("silver", "interventions"), "silver/cdc.py + Great Expectations", []),
        (lk("silver", "interventions"), lk("gold", "fait_interventions"), "gold/cube.py", []),
        (lk("gold", "fait_interventions"), lk("gold", "kpi_machine"), "gold/cube.py (KPI)", []),
        (lk("gold", "kpi_machine"), lk("gold", "kpi_rollup"), "gold/cube.py (ROLLUP)", []),
        (lk("gold", "fait_interventions"), lk("gold", "cube_pannes"), "gold/cube.py (CUBE)", []),
        (lk("bronze", "capteurs_history"), lk("silver", "capteurs"), "silver/capteurs.py (relit Kafka, même logique)", []),
        (lk("bronze", "capteurs_raw"), lk("silver", "capteurs"), "silver/capteurs.py", []),
        (lk("bronze", "capteurs_history"), lk("quarantine", "capteurs"), "rejets Great Expectations", []),
        (lk("silver", "capteurs"), lk("gold", "mesures_horaires"), "gold/mesures.py", []),
        (lk("gold", "mesures_horaires"), lk("gold", "features_ml"), "ml/features.py", []),
        (lk("gold", "features_ml"), lk("gold", "predictions"), "ml/scoring.py (modèle champion)", []),
    ]
    for de, vers, desc, cols in aretes:
        lignage(de, vers, desc, cols)
    print(f"[om] lignage : {len(aretes)} arêtes")


if __name__ == "__main__":
    connexion()
    if "--sans-ingestion" not in sys.argv:
        ingerer()
    enrichir()
    print("[om] RÉSULTAT : catalogue prêt sur http://localhost:8585")
