# =============================================================================
# Makefile du projet — commandes de pilotage de la plateforme
# Exécuté avec bash (Git Bash sous Windows) : aucune commande cmd/PowerShell.
#   make help   -> liste des cibles
# =============================================================================
SHELL := bash
.SHELLFLAGS := -eu -o pipefail -c
.DEFAULT_GOAL := help

# Git Bash convertit /opt/... en chemins Windows avant d'appeler docker.exe : on l'empêche.
export MSYS_NO_PATHCONV := 1

# docker compose avec les secrets (.env) ET les versions (docker/versions.env)
COMPOSE := docker compose --env-file .env --env-file docker/versions.env

.PHONY: help env check-env up up-full init smoke check ps logs down clean \
        generate-data generate-history load-history simulator simulator-stop \
        kafka-offsets kafka-sample demo replay governance demo-governance \
        ingestion streaming cdc-register cdc-status cdc-reset verif-bronze test-silver verif-silver spark-job \
        replay-rapport gold-cube verif-gold mlflow ml-features ml-train ml-score ml verif-ml \
        qualite airflow airflow-run airflow-status viz superset-dashboard superset-export grafana-dashboard metriques \
        droit-oubli verif-acces verif-roles verif-governance \
        livrables-outils captures captures-governance schema rapport slides livrables demo-panne demo-score \
        freeze-demo unfreeze-demo

# Lance un script PySpark ponctuel sur le cluster (ex. make spark-job JOB=tests/verif_bronze.py).
# --no-deps : le cluster doit déjà tourner (make up) ; sans cette option, « compose run » peut
# RECRÉER spark-master, ce qui coupe l'application streaming (constaté en Phase 5).
SPARK_SUBMIT = $(COMPOSE) --profile processing --profile tools run --rm --no-deps -T spark-client \
	bash -c '/opt/spark/bin/spark-submit --conf spark.driver.host=$$(hostname -i) /opt/spark_jobs/$(1)'

help: ## Affiche cette aide
	@grep -E '^[a-zA-Z_-]+:.*?## ' $(MAKEFILE_LIST) | \
	  awk 'BEGIN {FS = ":.*?## "}; {printf "  \033[36m%-16s\033[0m %s\n", $$1, $$2}'

# -----------------------------------------------------------------------------
# Environnement
# -----------------------------------------------------------------------------
env: ## Crée .env (secrets aléatoires) ou ajoute à un .env existant les nouvelles clés de .env.example
	@if [ -f .env ]; then bash scripts/env_update.sh; exit 0; fi
	@cp .env.example .env
	@# Chaque valeur "change_me_xxx" est remplacée par un secret aléatoire
	@while grep -q 'change_me_' .env; do \
	  secret=$$(openssl rand -hex 16); \
	  sed -i "0,/change_me_[a-z_]*/s//$$secret/" .env; \
	done
	@echo ".env créé avec des secrets aléatoires (ne jamais le versionner)."

check-env:
	@test -f .env || { echo "ERREUR : .env absent. Lancez 'make env' (ou cp .env.example .env)."; exit 1; }

# -----------------------------------------------------------------------------
# Cycle de vie
# -----------------------------------------------------------------------------
up: check-env ## Démarre la base (Postgres, Kafka, MinIO, init) + Spark
	$(COMPOSE) --profile processing up -d --build
	$(COMPOSE) --profile processing ps

up-full: check-env ## Démarre tout le profil full (hors gouvernance, arrêtée d'abord)
	$(COMPOSE) --profile governance stop openmetadata-server opensearch
	$(COMPOSE) --profile full up -d --build
	$(COMPOSE) --profile full ps

init: check-env ## Relance l'initialisation (topics, buckets, politiques)
	$(COMPOSE) run --rm -T init-kafka
	$(COMPOSE) run --rm -T init-minio

smoke: check-env ## Test Spark : écrit puis relit une table Delta sur MinIO
	$(COMPOSE) --profile processing --profile tools run --rm --no-deps -T spark-client \
	  bash -c '/opt/spark/bin/spark-submit --conf spark.driver.host=$$(hostname -i) /opt/spark_jobs/smoke_test.py'

check: check-env ## Vérifications de la Phase 0 (bases, topics, buckets, droits)
	@bash scripts/check_phase0.sh

ps: check-env ## État des conteneurs
	$(COMPOSE) --profile '*' ps

logs: check-env ## Logs (ex. make logs S=kafka)
	$(COMPOSE) --profile '*' logs --tail=100 $(S)

down: check-env ## Arrête tous les conteneurs (les données sont conservées)
	$(COMPOSE) --profile '*' down

clean: check-env ## Arrête tout ET SUPPRIME les volumes (données perdues)
	@read -r -p "Supprimer TOUS les volumes (Postgres, Kafka, MinIO) ? Tapez 'oui' : " rep; \
	  [ "$$rep" = "oui" ] || { echo "Annulé."; exit 1; }
	$(COMPOSE) --profile '*' down -v --remove-orphans

# -----------------------------------------------------------------------------
# Cibles des phases suivantes (pas encore implémentées)
# -----------------------------------------------------------------------------
generate-data: generate-history load-history ## Génère l'historique Parquet PUIS le rejoue dans Kafka

generate-history: check-env ## Génère l'historique Parquet + pannes.parquet dans ./data (ARGS=... pour changer les paramètres)
	$(COMPOSE) --profile tools run --rm -T --build generator python generer_historique.py $(ARGS)

load-history: check-env ## Rejoue l'historique Parquet dans le topic iot.sensors.history (Spark batch)
	$(call SPARK_SUBMIT,ingestion/history_to_kafka.py $(ARGS))

simulator: check-env ## Démarre le simulateur IoT temps réel (topic iot.sensors.raw)
	$(COMPOSE) --profile ingestion up -d --build iot-simulator

simulator-stop: check-env ## Arrête le simulateur IoT
	$(COMPOSE) --profile ingestion stop iot-simulator

kafka-offsets: check-env ## Nombre de messages par partition des topics capteurs
	@for t in iot.sensors.history iot.sensors.raw; do \
	  echo "== $$t"; \
	  $(COMPOSE) exec -T -e KAFKA_HEAP_OPTS=-Xmx128m kafka /opt/kafka/bin/kafka-get-offsets.sh \
	    --bootstrap-server localhost:9092 --topic $$t; \
	done

ingestion: check-env ## Démarre l'ingestion : Kafka Connect/Debezium, chargement base + CDC, simulateur, pannes live
	$(COMPOSE) --profile ingestion up -d --build
	$(COMPOSE) --profile ingestion ps

streaming: check-env ## Démarre l'application Spark streaming unique (Bronze/Silver/Gold)
	$(COMPOSE) --profile processing up -d --build spark-streaming

cdc-register: check-env ## (Re)charge la base maintenance et (ré)enregistre le connecteur Debezium
	$(COMPOSE) --profile ingestion run --rm -T init-cdc

cdc-status: check-env ## État du connecteur Debezium et du slot de réplication
	@$(COMPOSE) --profile ingestion exec -T kafka-connect curl -s http://localhost:8083/connectors/maintenance-cdc/status; echo
	@set -a; source .env; set +a; $(COMPOSE) exec -T postgres psql -U "$$POSTGRES_USER" -d maintenance \
	  -c "SELECT slot_name, plugin, active, pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)) AS retard_wal FROM pg_replication_slots;"

cdc-reset: check-env ## Supprime le connecteur Debezium, ses offsets ET le slot de réplication
	@bash scripts/cdc_reset.sh

verif-bronze: check-env ## Test : Bronze contient exactement les messages Kafka (ni perte ni doublon)
	$(call SPARK_SUBMIT,tests/verif_bronze.py)

test-silver: check-env ## Test unitaire : règles Great Expectations + pseudonymisation (jeu de données fixe)
	$(call SPARK_SUBMIT,tests/test_regles_ge.py)

verif-silver: check-env ## Test : conservation, quarantaine ≈ 0,2 %, aucun doublon, aucune donnée personnelle en Silver
	$(call SPARK_SUBMIT,tests/verif_silver.py)

spark-job: check-env ## Lance un script PySpark (JOB=chemin relatif à spark_jobs/)
	$(call SPARK_SUBMIT,$(JOB))

kafka-sample: check-env ## Affiche 3 messages d'un topic (T=iot.sensors.raw par défaut)
	$(COMPOSE) exec -T -e KAFKA_HEAP_OPTS=-Xmx128m kafka /opt/kafka/bin/kafka-console-consumer.sh \
	  --bootstrap-server localhost:9092 --topic $(or $(T),iot.sensors.raw) --from-beginning \
	  --max-messages 3 --property print.key=true

replay: check-env ## Rejeu Kappa : LOGIC_VERSION+1 (ou V=n), Silver et Gold relus depuis l'offset 0
	@bash scripts/replay.sh $(V)

replay-rapport: check-env ## Compare les versions de logique (Silver, quarantaine, Gold) et affiche les KPI
	$(call SPARK_SUBMIT,tests/rapport_versions.py)

gold-cube: check-env ## Reconstruit le cube et les KPI Gold en batch (même code que le streaming)
	$(call SPARK_SUBMIT,gold/cube_job.py)

verif-gold: check-env ## Test : cube, ROLLUP, KPI cohérents et watermark actif sur le live
	$(call SPARK_SUBMIT,tests/verif_gold.py)

# --- Machine learning (Phase 4) ------------------------------------------------
mlflow: check-env ## Démarre le serveur MLflow (http://localhost:5000)
	$(COMPOSE) --profile orchestration up -d --build mlflow

ml-features: check-env ## Construit gold/features_ml (fenêtres passées uniquement, label panne < 24 h)
	$(call SPARK_SUBMIT,ml/features.py)

ml-train: check-env ## Entraîne baseline + LR + GBT (MLflow), puis évalue et enregistre (alias « champion »)
	$(eval LOT := manuel-$(shell date -u +%Y%m%d-%H%M%S))
	$(call SPARK_SUBMIT,ml/entrainement.py --lot $(LOT))
	$(COMPOSE) --profile tools run --rm --no-deps -T spark-client python3 /opt/spark_jobs/ml/registre.py tout --lot $(LOT)

ml-score: check-env ## Score les 7 derniers jours avec le champion -> gold/predictions
	$(call SPARK_SUBMIT,ml/scoring.py)

ml: ml-features ml-train ml-score ## Chaîne ML complète (features, entraînement, scoring)

# --- MODE DÉMONSTRATION : prédiction visible en direct (soutenance) ----------------------------
# demo-panne : le simulateur dégrade progressivement la machine M (signature réaliste, accélérée :
# DUREE secondes au lieu de 24 à 72 h, puis panne) ; le scoring de démonstration tourne ensuite
# toutes les minutes et s'arrête dès que la machine est en alerte dans gold/predictions.
M ?= M-042
TYPE ?= roulement
DUREE ?= 600
demo-panne: check-env ## Démo : panne progressive forcée sur M (M=M-042 TYPE=roulement DUREE=600), puis scoring jusqu'à l'alerte
	$(eval DEPUIS := $(shell date +%s))
	$(COMPOSE) exec -T iot-simulator python demo_panne.py $(M) --type $(TYPE) --duree-s $(DUREE)
	$(call SPARK_SUBMIT,ml/scoring_demo.py --machine $(M) --depuis $(DEPUIS) --duree-min 12 --arret-sur-alerte)

demo-score: check-env ## Démo : scoring de l'heure en cours toutes les 30 s pendant 12 min (M= machine suivie)
	$(call SPARK_SUBMIT,ml/scoring_demo.py --machine $(M) --duree-min 12)

# Mode soutenance : DAG nocturne en pause + version du modèle figée (alias MLflow « demo ») pour le scoring de démo
freeze-demo: check-env ## Soutenance : gèle la plateforme (DAG en pause, version du champion figée pour la démo)
	bash scripts/gel_demo.sh gel
unfreeze-demo: check-env ## Après la soutenance : retire le gel (alias « demo » supprimé, DAG réactivé)
	bash scripts/gel_demo.sh degel

verif-ml: check-env ## Test : anti-fuite des features, découpage temporel, champion, table predictions
	$(call SPARK_SUBMIT,tests/verif_ml.py)

# --- Orchestration (Phase 5) ---------------------------------------------------
qualite: check-env ## Contrôles qualité batch (Great Expectations sur Silver et Gold)
	$(call SPARK_SUBMIT,qualite/controles_lot.py)

airflow: check-env ## Démarre Airflow + MLflow + Spark (http://localhost:8080, compte admin)
	@# build séparé : « up --build » reconstruirait aussi l'image Spark et pourrait recréer
	@# spark-master, ce qui coupe l'application streaming (relancée par son chien de garde).
	$(COMPOSE) --profile processing --profile orchestration build airflow
	$(COMPOSE) --profile processing --profile orchestration up -d airflow

airflow-run: check-env ## Active le DAG predimaint_pipeline et lance une exécution
	@bash scripts/airflow_run.sh

airflow-status: check-env ## État des dernières exécutions du DAG predimaint_pipeline
	$(COMPOSE) exec -T airflow airflow dags list-runs -d predimaint_pipeline -o table

# --- Restitution (Phase 6) -----------------------------------------------------
viz: check-env ## Démarre Superset, Prometheus, Grafana et l'exporteur Kafka (profil viz)
	$(COMPOSE) --profile viz build superset
	$(COMPOSE) --profile viz up -d superset kafka-exporter prometheus grafana

superset-dashboard: check-env ## (Re)construit le tableau de bord Superset par l'API (à faire une fois)
	MSYS_NO_PATHCONV=1 $(COMPOSE) exec -T superset python /app/predimaint/creer_dashboard.py

superset-export: check-env ## Exporte le tableau de bord dans superset/dashboard_predimaint.zip (versionné)
	MSYS_NO_PATHCONV=1 $(COMPOSE) exec -T superset superset export-dashboards -f /tmp/dashboard_predimaint.zip
	MSYS_NO_PATHCONV=1 docker cp $$($(COMPOSE) ps -q superset):/tmp/dashboard_predimaint.zip superset/dashboard_predimaint.zip

grafana-dashboard: ## Régénère le JSON du tableau de bord Grafana (monitoring/grafana/dashboards/)
	python monitoring/generer_dashboard_grafana.py

metriques: check-env ## Aperçu des métriques Prometheus (cibles et quelques séries)
	@curl -s http://localhost:9090/api/v1/targets | python -c "import json,sys; [print(t['labels']['job'], t['health']) for t in json.load(sys.stdin)['data']['activeTargets']]"

droit-oubli: check-env ## Droit à l'oubli d'un technicien, de bout en bout (make droit-oubli T=7)
	@test -n "$(T)" || { echo "usage : make droit-oubli T=<technicien_id>"; exit 1; }
	bash scripts/droit_oubli.sh $(T)

verif-acces: check-env ## Matrice des droits MinIO (spark_rw, bi_ro, mlflow_rw)
	bash scripts/verif_acces_minio.sh

verif-roles: check-env ## Rôle Superset Analyste : lecture OK, écriture et SQL Lab refusés
	python scripts/verif_superset_roles.py

demo: ## Met toute la plateforme en état de démonstration (idempotent) et affiche le bilan
	bash scripts/demo.sh

governance: check-env ## Démarre OpenMetadata (profil governance) après avoir arrêté full
	bash scripts/governance.sh

OM_RUN = MSYS_NO_PATHCONV=1 $(COMPOSE) --profile governance --profile tools run --rm --no-deps -T om-ingestion

demo-governance: check-env ## Catalogue : ingestion Delta Lake + Postgres, tags PII, glossaire, propriétaires, lignage
	$(COMPOSE) --profile tools build om-ingestion
	$(OM_RUN) python /gouvernance/demo_openmetadata.py

verif-governance: check-env ## Test : tables, colonnes, tags PII, glossaire, propriétaires et lignage dans OpenMetadata
	$(OM_RUN) python /gouvernance/verif_openmetadata.py

# -----------------------------------------------------------------------------
# Livrables (Phase 9) : captures d'écran, schéma, rapport PDF/Word, diapositives
# Outils dans outils/livrables (Node + Python), installés une fois par livrables-outils.
# -----------------------------------------------------------------------------
LIV = outils/livrables
LIV_PY = $(LIV)/.venv/Scripts/python   # Windows (Git Bash) ; sous Linux/macOS : .venv/bin/python

livrables-outils: ## Installe les outils des livrables (Playwright, mermaid-cli, Marp, pandoc, pypdf)
	cd $(LIV) && npm ci && npx playwright install chromium
	python -m venv $(LIV)/.venv && $(LIV_PY) -m pip install -r $(LIV)/requirements.txt

captures: ## Captures d'écran des interfaces du profil full (Superset, Grafana, MLflow, Airflow, Spark)
	cd $(LIV) && node captures.mjs full

captures-governance: ## Captures d'OpenMetadata (après make governance)
	cd $(LIV) && node captures.mjs governance

schema: ## Exporte le schéma Mermaid de docs/architecture.md en docs/captures/architecture.png
	cd $(LIV) && mkdir -p build && awk '/^```mermaid/{f=1;next} /^```/{if(f){exit}} f' ../../docs/architecture.md > build/architecture.mmd \
	  && npx mmdc -i build/architecture.mmd -o ../../docs/captures/architecture.png -b white -s 3 -w 1600

rapport: ## Construit docs/rapport/rapport.pdf et rapport.docx (pandoc + Chromium)
	$(LIV_PY) $(LIV)/construire_rapport.py

slides: ## Exporte les diapositives Marp en docs/soutenance.pdf et soutenance.pptx
	bash $(LIV)/construire_slides.sh

livrables: schema rapport slides ## Schéma, rapport et diapositives
