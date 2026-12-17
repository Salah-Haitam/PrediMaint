# Fiche de contribution individuelle — PrediMaint

> Livrable 5 du cahier des charges : « qui a fait quoi ». Établie à partir du journal de `CLAUDE.md` (section 14) et de
> l'historique Git (`git shortlog`, pull requests #1 à #8). **Chaque membre relit sa colonne et la signe** ; toute différence avec
> la réalité doit être corrigée avant la remise.

## 1. Répartition prévue (cahier des charges)

| Membre | Compte GitHub | Volet prévu |
|---|---|---|
| Rim ZAKI | `Rimzaky19` | Ingestion, lakehouse et qualité |
| Chouaib IKTACHE | `shovelbovel` | Analytics et ML |
| Haitam SALAH-EDDINE | `Salah-Haitam` | Orchestration, visualisation et gouvernance |

## 2. Réalisation effective, tâche par tâche

**Constat de l'historique Git** : les 23 commits du dépôt et les 8 pull requests ont été faits depuis le compte de Haitam. Aucune
relecture n'est enregistrée sur GitHub. Une grande partie du code a été écrite avec un **assistant de code** (voir la section 4).

| Phase | Tâche | Prévu pour | Réalisé par | Relecture |
|---|---|---|---|---|
| 0 | Squelette, Docker Compose, budget mémoire | Haitam | Haitam (avec assistant) | — |
| 1 | Générateur d'historique, simulateur IoT, rejeu dans Kafka | Haitam | Haitam (avec assistant) | Rim (PR #1, selon le journal) |
| 1 | Schéma Postgres, connecteur Debezium, pannes live | Chouaib | Haitam (avec assistant) | Rim, après coup : *à confirmer* |
| 1 | Bronze en streaming | Rim | Haitam (avec assistant) | Haitam |
| 2 | Silver, Great Expectations, quarantaine | Rim | Haitam (avec assistant) | Chouaib, après coup : *à confirmer* |
| 2 | Pseudonymisation | Haitam | Haitam (avec assistant) | Rim, après coup : *à confirmer* |
| 3 | Gold : cube et KPI | Chouaib | Haitam (avec assistant) | Haitam |
| 3 | Démonstration du rejeu Kappa | Rim | Haitam (avec assistant) | Chouaib, après coup : *à confirmer* |
| 4 | Features et modèle 1 | Chouaib | Haitam (avec assistant) | Rim, après coup : *à confirmer* |
| 4 | Modèle 2 et comparaison | Rim | Haitam (avec assistant) | Chouaib, après coup : *à confirmer* |
| 4 | MLflow et Model Registry | Haitam | Haitam (avec assistant) | Chouaib, après coup : *à confirmer* |
| 5 | DAG Airflow | Haitam | Haitam (avec assistant) | Rim, après coup : *à confirmer* |
| 6 | Tableau de bord Superset | Rim | Haitam (avec assistant) | Haitam |
| 6 | Grafana et Prometheus | Chouaib | Haitam (avec assistant) | Haitam |
| 7 | OpenMetadata | Haitam | Haitam (avec assistant) | Chouaib, après coup : *à confirmer* |
| 7 | Droit à l'oubli | Rim | Haitam (avec assistant) | Haitam |
| 7 | Rôles et accès | Chouaib | Haitam (avec assistant) | Haitam |
| 8 | README, `make demo`, intégration | Haitam | Haitam (avec assistant) | tous : *à confirmer* |
| 8 | Rapport et diapositives | tous | brouillon : Haitam (avec assistant) ; chaque membre complète ses parties | tous : *à compléter* |

Pour s'approprier chaque partie avant la soutenance, chaque membre dispose d'un guide par phase (`docs/guides/phase-N.md`) :
explication simple, exemple, schéma, commandes, démonstration et 5 questions probables du jury.

## 3. Contributions à compléter par chaque membre

Chaque membre décrit ici, honnêtement, ce qu'il a fait en plus du tableau ci-dessus : relectures effectives, tests sur sa machine,
rédaction, préparation de l'oral, idées retenues, etc.

### Rim ZAKI — ingestion, lakehouse et qualité

- *(à compléter par Rim)*
- Parties à présenter à la soutenance : données, ingestion et médaillon, rejeu Kappa, Superset (diapositives 2, 5, 6, 10).

### Chouaib IKTACHE — analytics et ML

- *(à compléter par Chouaib)*
- Parties à présenter : cube et KPI, ML, Grafana (diapositives 7, 8, 10).

### Haitam SALAH-EDDINE — orchestration, visualisation et gouvernance

- Pilotage du projet et intégration : décisions d'architecture (Kappa, application streaming unique, option A pour Airflow, DuckDB
  pour Superset, OpenMetadata hors `full`) et règles de travail (`CLAUDE.md`).
- Réalisation, avec un assistant de code, des phases 0 à 8 (tableau ci-dessus) : exécution, tests chiffrés, corrections des
  incidents (mémoire, idempotence, rejeu) et rédaction du journal.
- Parties à présenter : problème, architecture, Airflow, gouvernance et RGPD, conclusion (diapositives 1, 3, 4, 9, 11, 12).

## 4. Utilisation d'un assistant de code

Le code, les scripts et la documentation ont été produits en grande partie avec un assistant de code fondé sur un modèle de
langage, à partir des décisions, règles et contraintes consignées dans `CLAUDE.md`. L'assistant a été utilisé depuis le poste et le
compte de Haitam. Chaque livrable a été exécuté et vérifié par des contrôles chiffrés (`make verif-*`). Les relectures notées
« après coup » restent à faire et à confirmer par les personnes indiquées.

## 5. Signatures

| Membre | Date | Signature |
|---|---|---|
| Rim ZAKI | | |
| Chouaib IKTACHE | | |
| Haitam SALAH-EDDINE | | |
