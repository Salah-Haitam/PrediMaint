# Maintenance prédictive — Plateforme décisionnelle Big Data (Kappa)

Projet EMSI « Processus Décisionnel Big Data », réalisé en trinôme. C'est une plateforme de bout en bout : ingestion (Kafka KRaft et
CDC Debezium), lakehouse Delta Lake sur MinIO (Bronze, Silver, Gold), qualité (Great Expectations), cube Spark SQL, Spark MLlib,
Airflow et MLflow, Superset, Grafana, et OpenMetadata.

**Question prédictive** : la machine va-t-elle tomber en panne dans les prochaines 24 h ?

> État : **projet terminé** (12 phases, 0 à 11). Plan, décisions et journal : `CONTEXTE_PROJET.md`.

## Démonstration en une commande

```bash
make env     # une fois : .env avec des secrets aléatoires (jamais versionné)
make demo    # met toute la plateforme en état de démonstration et affiche le bilan
```

`make demo` est idempotent ; il saute chaque étape déjà faite :

1. construit les images ;
2. démarre le profil `full` et l'ingestion ;
3. attend les healthchecks ;
4. génère l'historique et le rejoue dans Kafka s'il est absent ;
5. vérifie le retard du streaming ;
6. lance le DAG d'apprentissage s'il n'y a pas encore de modèle champion ;
7. contrôle les droits d'accès ;
8. affiche les adresses des interfaces.

Durée : environ 45 minutes la première fois sur une machine neuve, 40 secondes ensuite. Le déroulé minuté de la soutenance est
dans `docs/demo_script.md`.

**Mode démonstration : une prédiction visible en direct.**

```bash
make demo-panne M=M-042     # TYPE=roulement DUREE=600 par défaut
```

Le simulateur dégrade M-042 progressivement : c'est une signature de panne réaliste, accélérée en 10 min au lieu de 24 à 72 h.
Un scoring de démonstration tourne toutes les 30 s, avec le modèle champion et son seuil. L'alerte est écrite dans
`gold/predictions` en 5 à 8 min (mesuré), puis apparaît dans Superset (compteur « Machines en alerte » et « Top 10 des machines par risque »).
Ce mode sert **uniquement à la soutenance** ; en fonctionnement normal, le scoring est nocturne (DAG Airflow).

**Gel pour la soutenance.** La veille, `make freeze-demo` met le DAG nocturne en pause et fige la version du modèle utilisée
par le scoring de démo (alias MLflow `demo`). `make demo` affiche « PLATEFORME GELÉE » et la version. Après la soutenance :
`make unfreeze-demo`.

## Livrables

| Livrable | Fichier |
|---|---|
| Rapport technique (21 pages, dont titre, sommaire et annexes) | `docs/rapport/rapport.pdf`, `rapport.docx` (source : `rapport.md`) |
| Correspondance avec le cahier des charges | `docs/rapport/conformite_cdc.md` |
| Support de soutenance (14 diapositives) | `docs/soutenance.pdf`, `soutenance.pptx` (source Marp : `soutenance.md`) |
| Captures des interfaces et schéma d'architecture | `docs/captures/` |
| Questions probables du jury, avec réponses | `docs/questions_jury.md` |
| Ce qui reste à faire par le trinôme | `docs/checklist_finale.md` |
| Script de démonstration minuté, avec plan B | `docs/demo_script.md` |
| Fiche de contribution individuelle | `docs/fiche_contribution.md` |
| Fiche de proposition | `docs/fiche_proposition.md` |
| Architecture, budget mémoire | `docs/architecture.md` |
| Choix, incidents et limites, phase par phase | `docs/notes_rapport.md` |
| Guides par phase (explication, démonstration, questions du jury) | `docs/guides/phase-N.md` |
| Registre RGPD | `governance/registre_rgpd.md` |

Les livrables se régénèrent avec les outils de `outils/livrables/` (Node et Python, installés une fois par
`make livrables-outils`) : `make captures` (plateforme démarrée), `make captures-governance` (après `make governance`),
`make schema`, `make rapport`, `make slides`.

## Prérequis

| Outil | Version |
|---|---|
| Windows 10/11 avec Docker Desktop (WSL2) | — |
| PC | 16 Go de RAM |
| Docker Compose | v2.17 ou plus récent (plusieurs `--env-file`) |
| Git Bash | avec `make` (`choco install make`) et `openssl` (fourni avec Git Bash) |

**Limiter la RAM de WSL2** (une seule fois) :
1. Copier `docs/wslconfig.example` vers `%UserProfile%\.wslconfig`.
2. Lancer `wsl --shutdown`.
3. Redémarrer Docker Desktop.

## Démarrer en tant que membre du trinôme

1. **Cloner le dépôt**
   ```bash
   git clone https://github.com/Salah-Haitam/PrediMaint.git
   cd PrediMaint
   ```
2. **Configurer Git avec SON compte.** Chacun committe sous son nom, ce qui sert à la fiche de contribution.
   ```bash
   git config user.name  "Prénom NOM"
   git config user.email "adresse-du-compte-github@exemple.com"
   ```
3. **Créer son `.env`** (jamais versionné) :
   ```bash
   make env                  # mots de passe aléatoires
   # ou : cp .env.example .env, puis remplacer les change_me_*
   ```
4. **Limiter la RAM de WSL2** :
   - copier `docs/wslconfig.example` vers `%UserProfile%\.wslconfig` ;
   - lancer `wsl --shutdown` ;
   - redémarrer Docker Desktop.
5. **Démarrer et vérifier l'environnement** :
   ```bash
   make up       # Postgres, Kafka, MinIO, Spark
   make check    # bases, topics, buckets, droits MinIO
   make smoke    # Spark -> MinIO -> Delta
   ```
6. **Créer sa branche de tâche.** Les tâches et relecteurs sont listés dans `CONTEXTE_PROJET.md`, section 10.
   ```bash
   git switch main && git pull
   git switch -c phase-N-<tache>       # ex. phase-1-bronze-streaming
   ```
7. **Ouvrir une pull request vers `main`**, relue par la personne indiquée dans `CONTEXTE_PROJET.md`.

> Avec un assistant IA, lui faire lire `CONTEXTE_PROJET.md` en premier : ce fichier contient tout le contexte, les règles et les décisions du projet.
>
> Le cahier des charges (PDF fourni par l'enseignant) n'est **pas** versionné dans ce dépôt. Il est à récupérer sur la plateforme du cours.

## Démarrage rapide

```bash
make env      # crée .env avec des mots de passe aléatoires (non versionné)
make up       # démarre Postgres, Kafka, MinIO, Spark ; les conteneurs init créent topics et buckets
make check    # vérifie bases, topics, buckets, droits MinIO, version de Python
make smoke    # Spark écrit puis relit une table Delta sur MinIO
make help     # liste des commandes
```

Données (Phase 1) :

```bash
make generate-data   # historique Parquet (~6,5 M relevés, seed 42) PUIS rejeu dans le topic iot.sensors.history
make simulator       # flux IoT temps réel -> iot.sensors.raw
make kafka-offsets   # nombre de messages par topic
```

Les formats des données sont décrits dans `docs/contrats_donnees.md`.

CDC, Bronze et Silver (Phases 1 et 2) :

```bash
make ingestion       # Debezium + base maintenance + simulateur + pannes live
make streaming       # application Spark streaming unique : Bronze + Silver
make verif-bronze    # Bronze = Kafka (ni perte ni doublon)
make test-silver     # règles Great Expectations + pseudonymisation (test unitaire)
make verif-silver    # quarantaine ≈ 0,2 %, aucun doublon, aucune donnée personnelle en Silver
```

Gold, rejeu et ML (Phases 3 et 4) :

```bash
make verif-gold     # cube, KPI et agrégats horaires cohérents avec Silver
make replay          # incrémente LOGIC_VERSION et relit Kafka depuis l'offset 0
make mlflow          # serveur MLflow (http://localhost:5000)
make ml              # features -> baseline + régression logistique + GBT -> alias « champion » -> gold/predictions
make verif-ml        # anti-fuite des features, découpage temporel, champion, table des prédictions
```

Orchestration (Phase 5) : le streaming tourne en continu ; Airflow lance chaque nuit le batch.

```bash
make airflow         # Airflow + MLflow (http://localhost:8080, compte admin / AIRFLOW_ADMIN_PASSWORD)
make airflow-run     # active le DAG predimaint_pipeline et lance une exécution (≈ 25 min)
make airflow-status  # état des exécutions
make qualite         # la première tâche du DAG, seule : contrôles Great Expectations sur Silver et Gold
```

Restitution (Phase 6) :

```bash
make viz                 # Superset (tableau de bord importé automatiquement), Prometheus, Grafana, kafka-exporter
make metriques           # état des cibles Prometheus
make superset-dashboard  # reconstruit le tableau de bord Superset par l'API ; make superset-export le versionne
```

Gouvernance, RGPD et sécurité (Phase 7) :

```bash
make droit-oubli T=7     # droit à l'oubli d'un technicien : Postgres, Kafka (tombstone + compaction), Bronze, Silver, Gold, VACUUM
make verif-acces         # matrice des droits MinIO (spark_rw, bi_ro, mlflow_rw)
make verif-roles         # rôle Superset Analyste : lecture seule, sans SQL Lab
make governance          # ARRÊTE full puis démarre OpenMetadata (jamais les deux ensemble)
make demo-governance     # catalogue : Delta Lake + Postgres, tags PII, glossaire, propriétaires, lignage
make verif-governance    # contrôle du catalogue par l'API
make up-full             # revient au profil full (arrête OpenMetadata)
```

Un guide par phase, avec démonstration et questions du jury : `docs/guides/phase-N.md`.

Sans `make`, `scripts/compose.sh` remplace `docker compose`. Il passe `.env` et `docker/versions.env` :

```bash
./scripts/compose.sh --profile processing up -d --build
./scripts/compose.sh ps
```

## Interfaces web (accessibles uniquement en local)

| Service | URL | Identifiants |
|---|---|---|
| Console MinIO | http://localhost:9001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` (`.env`) |
| Spark master | http://localhost:8180 | — |
| Spark worker | http://localhost:8181 | — |
| MLflow | http://localhost:5000 | — (accès local uniquement) |
| Airflow | http://localhost:8080 | `admin` / `AIRFLOW_ADMIN_PASSWORD` (`.env`) |
| Superset | http://localhost:8088/superset/dashboard/predimaint/ | `admin` / `SUPERSET_ADMIN_PASSWORD` |
| Superset (lecture seule) | même URL | `analyste` / `SUPERSET_ANALYSTE_PASSWORD` |
| OpenMetadata (profil governance) | http://localhost:8585 | `admin@predimaint.local` / `OPENMETADATA_ADMIN_PASSWORD` |
| Grafana | http://localhost:3000 | `admin` / `GRAFANA_ADMIN_PASSWORD` |
| Prometheus | http://localhost:9090 | — |
| PostgreSQL | `localhost:5432` | `POSTGRES_USER` / `POSTGRES_PASSWORD` |
| Kafka (depuis l'hôte) | `localhost:29092` | — |

## Organisation du dépôt

| Dossier | Contenu |
|---|---|
| `docker/` | `versions.env` (source unique des versions), Dockerfiles (Spark, Airflow, Superset, ingestion OpenMetadata), init Postgres |
| `scripts/` | `init.sh` (topics, buckets, politiques), `demo.sh`, `replay.sh`, `droit_oubli.sh`, `governance.sh`, contrôles d'accès |
| `spark_jobs/` | jobs Bronze, Silver, Gold et ML (plus `smoke_test.py`) |
| `docs/` | architecture, notes pour le rapport, guides par phase, rapport, soutenance, démonstration, fiches |
| `data_generator/`, `ingestion/`, `quality/`, `airflow/`, `monitoring/`, `superset/` | générateurs, CDC, qualité, DAG, supervision, tableau de bord et rôles |
| `governance/` | registre RGPD, droit à l'oubli, démo et contrôle OpenMetadata |

## Sécurité

- Les secrets sont uniquement dans `.env`, qui n'est jamais versionné. `.env.example` sert de modèle.
- Il y a un utilisateur PostgreSQL par service, et quatre comptes MinIO : root (administration), `spark_rw` (seul sur `bronze`),
  `bi_ro` (lecture seule sur `gold`) et `mlflow_rw` (bucket `mlflow`) ; `make verif-acces` vérifie la matrice.
- Superset : rôles `Admin` et `Analyste` (lecture seule, sans SQL Lab) ; `make verif-roles`.
- RGPD : registre des traitements `governance/registre_rgpd.md`, pseudonymisation dès Silver, `make droit-oubli`.
- Tous les ports sont liés à `127.0.0.1`.
