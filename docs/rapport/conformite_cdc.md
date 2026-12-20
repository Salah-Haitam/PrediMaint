# Conformité au cahier des charges

Table de correspondance entre chaque exigence du cahier des charges (« Projet Processus Décisionnel BigData », EMSI) et
l'endroit où le rapport ou le dépôt y répond. Les numéros de page renvoient à `docs/rapport/rapport.pdf` (21 pages,
version du 20/12/2026, v1.5) ; ils changent si le rapport est modifié puis reconstruit.

Légende : ✅ couvert et vérifié · ⚠️ couvert avec une limite assumée (expliquée dans la colonne Remarque).

## 1. Volets à couvrir (§ 1 du cahier des charges)

| Exigence | Où dans le rapport | Où dans le dépôt | État | Remarque |
|---|---|---|---|---|
| Ingestion en flux avec Kafka Connect, Debezium ou NiFi | § 3.1 Kafka et CDC (p. 7) | `ingestion/`, service `kafka-connect`, `make cdc-status` | ✅ | Debezium 2.7 sur PostgreSQL, en plus du flux IoT |
| Stockage en Delta Lake (ou Iceberg) | § 2.1 (p. 5), § 3.2 (p. 7) | `spark_jobs/bronze`, `silver`, `gold` | ✅ | Delta 3.3 sur MinIO (S3A) |
| Qualité avec Great Expectations | § 3.3 (p. 8) | `quality/suites.py`, `spark_jobs/silver/validation.py` | ✅ | GE dans `foreachBatch`, quarantaine avec la raison du rejet |
| Cube analytique avec Spark SQL | § 4 (p. 8) | `spark_jobs/gold/cube.py` | ✅ | `CUBE` et `ROLLUP`, schéma en étoile |
| Au moins un modèle Spark MLlib, avec feature engineering | § 5.1 à 5.3 (p. 9–10) | `spark_jobs/ml/` | ✅ | 2 modèles MLlib + une règle de référence |
| Toute la chaîne dans un DAG Airflow, avec suivi MLflow | § 5.4 (p. 11), § 6 (p. 11) | `airflow/dags/predimaint_pipeline.py` | ✅ | Captures : Airflow (p. 12), MLflow (p. 11) |
| Dashboard métier (Superset ou équivalent) | § 7.1 (p. 12) | `superset/` (export ZIP) | ✅ | Capture avec le rôle Analyste |
| Monitoring temps réel (Grafana) | § 7.2 (p. 14) | `monitoring/` | ✅ | Capture : débit Kafka, lag, capteurs |
| Catalogue de métadonnées | § 8.5 (p. 17) | `governance/demo_openmetadata.py` | ✅ | OpenMetadata, connecteur Delta Lake natif ; captures tags et lignage |
| Sécurité | § 8.4 (p. 16) | `scripts/verif_acces_minio.sh`, `superset/roles.py` | ✅ | MinIO 18/18, rôle Analyste 6/6 |
| Conformité RGPD | § 8.1 à 8.3 (p. 15–16) | `governance/registre_rgpd.md`, `governance/droit_oubli.py` | ✅ | Registre, pseudonymisation, droit à l'oubli de bout en bout |

## 2. Trinôme et sujet (§ 2)

| Exigence | Où dans le rapport | Où dans le dépôt | État | Remarque |
|---|---|---|---|---|
| Rôles répartis explicitement (ingestion/lakehouse/qualité ; analytics/ML ; orchestration/visualisation/gouvernance) | § 11.1 (p. 19) | `CONTEXTE_PROJET.md` § 10, `docs/fiche_contribution.md` | ⚠️ | Répartition prévue respectée sur le papier ; la fiche de contribution dit honnêtement qui a écrit le code (voir § 11.2–11.3) |
| Fiche de proposition (1 page) : titre, sources, architecture, question, RGPD, rôles et stack | — | `docs/fiche_proposition.md` | ✅ | Les 6 rubriques demandées |
| Au moins une source en flux ou en CDC | § 1.3 (p. 4), § 3.1 (p. 7) | `data_generator/simulateur_iot.py`, Debezium | ✅ | Les deux : flux IoT et CDC |
| Données réalistes, volume qui justifie un traitement distribué | § 1.3 (p. 4) | `data_generator/generer_historique.py` | ⚠️ | 6,46 M relevés synthétiques (graine fixe) ; limite « données synthétiques » discutée en § 10 |
| Une dimension batch et une dimension temps réel | § 1.3 (p. 4), § 2.2 (p. 5) | — | ✅ | Historique rejoué + flux live ; entraînement nocturne |
| Cas ML exploitable avec Spark MLlib | § 1.2 (p. 4), § 5 (p. 9) | — | ✅ | Panne dans les 24 h (classification binaire) |
| Faisabilité sur Docker Compose en local | § 9 (p. 18) | `docker-compose.yml`, `docs/architecture.md` | ✅ | Profil `full` ≤ 11 Go de limites, ≈ 5,9 Go mesurés au repos |

## 3. Architecture et médaillon (§ 3)

| Exigence | Où dans le rapport | Où dans le dépôt | État | Remarque |
|---|---|---|---|---|
| Choix Lambda ou Kappa, justifié par le cas métier | § 2.2 (p. 5) | `docs/notes_rapport.md` | ✅ | Kappa : sources nativement événementielles, logique unique |
| Kappa : démontrer le rejeu depuis Kafka après changement de logique | § 2.3 (p. 6) | `scripts/replay.sh` (`make replay`) | ✅ | v1 → v2 : 6 444 864 → 6 448 094 relevés Silver |
| Kappa : risque « durée de rétention et coût du rejeu » traité | § 2.4 (p. 6) | `scripts/init.sh` (rétention des topics) | ✅ | Rétention infinie sans PII, rejeu ≈ 15 min, topics CDC compactés |
| Données à travers Bronze, Silver, Gold sur Delta Lake | § 2.1 (p. 5), § 3.2 (p. 7) | `make verif-bronze`, `verif-silver`, `verif-gold` | ✅ | |
| Bronze : brut, sans perte, horodatage d'ingestion et source | § 3.2 (p. 7) | `spark_jobs/bronze/` | ✅ | `ingestion_ts`, `source` ; Bronze = Kafka (0 doublon, 0 manquant) |
| Silver : nettoyé, dédupliqué, typé, conforme ; GE à l'entrée | § 3.3 (p. 8) | `spark_jobs/silver/` | ✅ | |
| Gold : agrégats métier (cube, features ML, indicateurs) consommés par SQL, ML et dashboard | § 4 (p. 8), § 5.1 (p. 9), § 7.1 (p. 12) | `spark_jobs/gold/`, `spark_jobs/ml/features.py` | ✅ | |
| Schéma d'architecture (composants, flux, couches) | § 2.1 (p. 5) : vue simplifiée ; annexe C (p. 21) : schéma détaillé, page entière en paysage | `docs/architecture.md`, `docs/captures/architecture.png` | ✅ | |
| Justification du choix avec ses limites | § 2.2 et § 2.4 (p. 5–7), § 10 (p. 18) | — | ✅ | |

## 4. Livrables finaux (§ 4)

| Livrable | Où | État | Remarque |
|---|---|---|---|
| Dépôt Git avec README, docker-compose et jeu de données ou script de génération | `README.md`, `docker-compose.yml`, `data_generator/` (`make generate-data`) | ✅ | Données générées, non versionnées (`data/`) |
| Rapport technique de 15 à 20 pages | `docs/rapport/rapport.pdf`, `rapport.docx` | ✅ | 21 pages au total : page de titre, table des matières, 18 pages de contenu (§ 1 à 11) et annexes A à C |
| … contenant : problématique | § 1 (p. 3–4) | ✅ | |
| … architecture et justification | § 2 (p. 5–7) | ✅ | |
| … choix techniques | § 3, 4, 6, 7 (p. 7–15) | ✅ | |
| … résultats ML | § 5.3 (p. 10) | ✅ | AUC, F1, précision, rappel ; matrice de confusion dans MLflow |
| … gouvernance et RGPD | § 8 (p. 15–18) | ✅ | |
| … limites | § 2.4 (p. 6–7), § 10 (p. 18) | ✅ | |
| Support de soutenance (10 à 15 diapositives) | `docs/soutenance.pdf`, `docs/soutenance.pptx` (source `docs/soutenance.md`) | ✅ | 14 diapositives |
| Démonstration en direct, de l'ingestion au dashboard | `make demo` (`scripts/demo.sh`), `docs/demo_script.md` | ✅ | Captures de secours dans `docs/captures/` ; vidéo de secours à enregistrer (voir `docs/checklist_finale.md`) |
| Fiche de contribution individuelle | `docs/fiche_contribution.md` | ✅ | Sections des 3 membres remplies, contraintes matérielles expliquées ; signatures à la main sur la version imprimée |

## Points d'attention avant le rendu

- Les sections personnelles de la fiche de contribution et les relectures restent à faire par les membres concernés
  (`docs/checklist_finale.md`).
- Le rapport est la conversion de `rapport.md` : toute correction se fait dans le Markdown, puis
  `outils/livrables/.venv/Scripts/python outils/livrables/construire_rapport.py` régénère le PDF et le Word. Mettre à jour
  les numéros de page de ce tableau ensuite.
