# Fiche de proposition — PrediMaint

**Trinôme** : Rim ZAKI · Chouaib IKTACHE · Haitam SALAH-EDDINE — EMSI, Processus Décisionnel Big Data

## 1. Titre et problème métier

**Maintenance prédictive de machines industrielles.** Une panne non prévue arrête une ligne et coûte bien plus cher qu'une
intervention planifiée. Nous voulons anticiper les pannes à partir des capteurs des machines (température, vibration, pression,
vitesse), et suivre la performance de la maintenance sur 3 sites, 9 lignes et 100 machines.

## 2. Sources de données

| Source | Nature | Volume | Accès |
|---|---|---|---|
| Capteurs temps réel | relevés JSON (4 capteurs, `machine_id`) | ≈ 20 messages/s | **flux Kafka** (simulateur Python) |
| Historique capteurs | Parquet généré (graine fixe, 450 jours, relevé toutes les 10 min) | **≈ 6,5 millions de relevés** | rejoué dans Kafka |
| GMAO | PostgreSQL : machines, interventions, pièces, techniciens | ≈ 3 000 interventions, 24 techniciens | **CDC Debezium** |

Les données sont réalistes (dégradations progressives avant panne, pannes soudaines, anomalies), et leur volume justifie un
traitement distribué. Le projet a une dimension temps réel (capteurs, CDC) et une dimension batch (historique, entraînement).

## 3. Architecture : Kappa

Toutes les sources sont des événements : mesures horodatées, changements de la base. Nous choisissons **Kappa** : un journal Kafka
unique et **une seule logique** en Spark Structured Streaming, au lieu de deux codes batch et streaming qui risqueraient de
diverger. L'historique est lui aussi rejoué dans Kafka. Nous démontrerons le **rejeu** depuis l'offset 0 après un changement de
logique. Les risques identifiés sont la durée de rétention (infinie pour les capteurs) et le coût du rejeu. Le médaillon
Bronze / Silver / Gold est stocké en Delta Lake sur MinIO.

## 4. Question prédictive et indicateurs

- **Question** : *la machine va-t-elle tomber en panne dans les 24 prochaines heures ?* C'est une classification binaire, entraînée
  avec Spark MLlib (au moins 2 modèles comparés). Les features sont calculées sur des fenêtres glissantes : moyennes mobiles,
  écarts-types, lags. Évaluation : AUC, F1, matrice de confusion.
- **Indicateurs**, par machine, ligne et site (cube Spark SQL) : taux de pannes, MTBF, MTTR, disponibilité, coût des interventions.

## 5. Données personnelles et RGPD

- Seuls les **techniciens** (matricule, nom, prénom, email) sont des données personnelles. Les capteurs n'en contiennent pas.
- **Pseudonymisation dès Silver** : hash salé (HMAC) du matricule ; email, nom et prénom supprimés.
- Accès cloisonnés : seul le compte de traitement lit Bronze ; la BI lit Gold en lecture seule.
- **Droit à l'oubli** : suppression à la source, tombstone sur le topic Kafka compacté, `DELETE` et `VACUUM` dans Delta.
- Registre des traitements et catalogue avec tags PII.

## 6. Rôles et stack

| Membre | Rôle |
|---|---|
| Rim ZAKI | Ingestion, lakehouse et qualité |
| Chouaib IKTACHE | Analytics et ML |
| Haitam SALAH-EDDINE | Orchestration, visualisation et gouvernance |

**Stack** (Docker Compose en local, 11 Go de RAM) :

- Kafka 3.8 (KRaft), Kafka Connect et Debezium ;
- Spark 3.5 (Structured Streaming, SQL, MLlib), Delta Lake sur MinIO, Great Expectations ;
- Airflow 2.10 et MLflow ;
- Superset, Prometheus et Grafana ;
- OpenMetadata.
