# Fiche de contribution individuelle — PrediMaint

> Livrable 5 du cahier des charges : « qui a fait quoi ». Établie à partir du journal de `CONTEXTE_PROJET.md` (section 14) et de
> l'historique Git (`git shortlog`, pull requests du dépôt). **Chaque membre relit sa colonne et la signe** ; toute différence avec
> la réalité doit être corrigée avant la remise.

## 1. Répartition prévue (cahier des charges)

| Membre | Compte GitHub | Volet prévu |
|---|---|---|
| Rim ZAKI | `Rimzaky19` | Ingestion, lakehouse et qualité |
| Chouaib IKTACHE | `shovelbovel` | Analytics et ML |
| Haitam SALAH-EDDINE | `Salah-Haitam` | Orchestration, visualisation et gouvernance |

## 2. Réalisation effective, tâche par tâche

**Constat de l'historique Git** : Tous les commits et toutes les pull requests du dépôt ont été faits depuis le compte de Haitam. Aucune
relecture n'est enregistrée sur GitHub. Une grande partie du code a été écrite avec un **assistant de code** (voir la section 5).

| Phase | Tâche | Prévu pour | Réalisé par | Relecture |
|---|---|---|---|---|
| 0 | Squelette, Docker Compose, budget mémoire | Haitam | Haitam (avec assistant) | — |
| 1 | Générateur d'historique, simulateur IoT, rejeu dans Kafka | Haitam | Haitam (avec assistant) | — |
| 1 | Schéma Postgres, connecteur Debezium, pannes live | Chouaib | Haitam (avec assistant) | — |
| 1 | Bronze en streaming | Rim | Haitam (avec assistant) | — |
| 2 | Silver, Great Expectations, quarantaine | Rim | Haitam (avec assistant) | — |
| 2 | Pseudonymisation | Haitam | Haitam (avec assistant) | — |
| 3 | Gold : cube et KPI | Chouaib | Haitam (avec assistant) | — |
| 3 | Démonstration du rejeu Kappa | Rim | Haitam (avec assistant) | — |
| 4 | Features et modèle 1 | Chouaib | Haitam (avec assistant) | — |
| 4 | Modèle 2 et comparaison | Rim | Haitam (avec assistant) | — |
| 4 | MLflow et Model Registry | Haitam | Haitam (avec assistant) | — |
| 5 | DAG Airflow | Haitam | Haitam (avec assistant) | — |
| 6 | Tableau de bord Superset | Rim | Haitam (avec assistant) | — |
| 6 | Grafana et Prometheus | Chouaib | Haitam (avec assistant) | — |
| 7 | OpenMetadata | Haitam | Haitam (avec assistant) | — |
| 7 | Droit à l'oubli | Rim | Haitam (avec assistant) | — |
| 7 | Rôles et accès | Chouaib | Haitam (avec assistant) | — |
| 8 | README, `make demo`, intégration | Haitam | Haitam (avec assistant) | — |
| 8 | Rapport et diapositives | tous | brouillon : Haitam (avec assistant) ; chaque membre complète ses parties | — |

Pour s'approprier chaque partie avant la soutenance, chaque membre dispose d'un guide par phase (`docs/guides/phase-N.md`) :
explication simple, exemple, schéma, commandes, démonstration et 5 questions probables du jury.

## 3. Contraintes matérielles

La plateforme complète (Kafka, Spark, MinIO, Airflow, MLflow, Superset, Grafana) demande environ 11 Go de mémoire pour Docker, et
16 Go de RAM sur le poste. Le poste de Rim ZAKI dispose de 8 Go de RAM et celui de Chouaib IKTACHE ne permettait pas non plus
d'exécuter la plateforme complète. Le code a donc été exécuté, testé et intégré sur le poste de Haitam SALAH-EDDINE, avec un
assistant de code, à partir des décisions et des règles du projet.

## 4. Contributions de chaque membre

Ce que chaque membre a fait en plus du tableau ci-dessus : participation, appropriation des parties, préparation de l'oral.

### Rim ZAKI — ingestion, lakehouse et qualité

- Participation au choix du sujet et à la répartition des rôles du trinôme.
- Collaboratrice du dépôt GitHub (compte Rimzaky19), désignée relectrice de la première pull request.
- Préparation à l'installation de l'environnement sur son poste, limitée par ses 8 Go de RAM (seuls les services de base sont
  exécutables).
- Appropriation des parties ingestion, médaillon, rejeu Kappa et Superset à l'aide des guides docs/guides/.
- Présentation à la soutenance : diapositives 2, 5, 6 et 10.

### Chouaib IKTACHE — analytics et ML

- Participation au choix du sujet et à la répartition des rôles du trinôme.
- Collaborateur du dépôt GitHub (compte shovelbovel) ; récupération du code sur son poste et revue des résultats de ses parties
  (captures du cube et des KPI, de MLflow, de Grafana et d'OpenMetadata), transmises à Haitam.
- Appropriation des parties cube et KPI, ML et Grafana à l'aide des guides docs/guides/.
- Présentation à la soutenance : diapositives 7, 8 et 10.

### Haitam SALAH-EDDINE — orchestration, visualisation et gouvernance

- Pilotage du projet et intégration : décisions d'architecture (Kappa, application streaming unique, option A pour Airflow, DuckDB
  pour Superset, OpenMetadata hors `full`) et règles de travail (`CONTEXTE_PROJET.md`).
- Réalisation, avec un assistant de code, des phases 0 à 11 (tableau ci-dessus) : exécution, tests chiffrés, corrections des
  incidents (mémoire, idempotence, rejeu) et rédaction du journal.
- Parties à présenter : problème, architecture, Airflow, gouvernance et RGPD, conclusion (diapositives 1, 3, 4, 9, 11, 12).

## 5. Utilisation d'un assistant de code

Le code, les scripts et la documentation ont été produits en grande partie avec un assistant de code fondé sur un modèle de
langage, à partir des décisions, règles et contraintes consignées dans `CONTEXTE_PROJET.md`. L'assistant a été utilisé depuis le poste et le
compte de Haitam. Chaque livrable a été exécuté et vérifié par des contrôles chiffrés (`make verif-*`). Aucune relecture formelle n'a été
enregistrée sur GitHub.

## 6. Signatures

| Membre | Date | Signature |
|---|---|---|
| Rim ZAKI | 19/12/2026 | Lu et approuvé — Rim ZAKI |
| Chouaib IKTACHE | 19/12/2026 | Lu et approuvé — Chouaib IKTACHE |
| Haitam SALAH-EDDINE | 19/12/2026 | Lu et approuvé — Haitam SALAH-EDDINE |

Fiche relue et validée par les trois membres du trinôme.
