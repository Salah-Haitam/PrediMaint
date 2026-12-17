# Registre des activités de traitement (RGPD, article 30) — PrediMaint

> Responsable : Haitam SALAH-EDDINE (avec assistant) — volet gouvernance.
> Contexte : projet pédagogique EMSI. **Toutes les données sont synthétiques** (seed 42) :
> aucune personne réelle n'est concernée. Le registre est tenu comme si la plateforme était en production,
> pour montrer la démarche.

## 1. Identification

| Rubrique | Contenu |
|---|---|
| Responsable du traitement | Exploitant industriel (fictif) des 3 sites de production |
| Contact RGPD / DPO | Référent données du projet (Haitam SALAH-EDDINE) |
| Plateforme | PrediMaint : lakehouse Kappa (Kafka, Spark, Delta Lake sur MinIO), local Docker Compose |
| Date de mise à jour | 17/12/2026 |

## 2. Traitements

### T1 — Gestion des interventions de maintenance (source opérationnelle)

| Rubrique | Contenu |
|---|---|
| Finalité | Planifier et tracer les interventions correctives et préventives sur les machines |
| Base légale | Intérêt légitime / exécution du contrat de travail (art. 6.1.b et 6.1.f) |
| Personnes concernées | Techniciens de maintenance (24) |
| Données | `technicien_id`, matricule, nom, prénom, email professionnel, site |
| Données sensibles (art. 9) | Aucune |
| Stockage | PostgreSQL, base `maintenance` (utilisateur `maintenance_app`) |
| Destinataires | Responsables de maintenance du site |
| Durée de conservation | Durée de l'emploi + 5 ans (preuve des interventions), puis effacement |

### T2 — Capture des changements et archive brute (Bronze)

| Rubrique | Contenu |
|---|---|
| Finalité | Journal de référence de la plateforme (rejeu Kappa, audit) |
| Données | Copie brute des événements CDC Debezium, **PII en clair** (topic `maintenance.public.techniciens`, table `bronze/cdc_techniciens`) |
| Mesures | Topic CDC **compacté** (dernier état par clé, tombstone = effacement) ; bucket `bronze` accessible **uniquement** au compte `spark_rw` |
| Durée de conservation | Kafka : dernier état par clé (compaction) ; Bronze : jusqu'à l'effacement de la personne |

### T3 — Analyse décisionnelle et prédiction des pannes (Silver, Gold, ML)

| Rubrique | Contenu |
|---|---|
| Finalité | KPI de maintenance (MTBF, MTTR, disponibilité, coûts), prédiction des pannes à 24 h |
| Base légale | Intérêt légitime (amélioration de la disponibilité des machines) |
| Données | **Pseudonymisées** : `technicien_id` + `matricule_hash` = HMAC-SHA256(`PII_SALT`, matricule) ; email, nom, prénom **supprimés** dès Silver |
| Minimisation | Le modèle ML n'utilise **aucune** donnée de technicien (capteurs et historique des machines uniquement) |
| Destinataires | Analystes (Superset, rôle `Analyste` en lecture seule, compte MinIO `bi_ro` limité à `gold`) |
| Profilage / décision automatisée | Non : les prédictions portent sur les machines, pas sur les personnes |

### T4 — Supervision technique

| Rubrique | Contenu |
|---|---|
| Finalité | Surveiller Kafka, Spark et les capteurs (Prometheus, Grafana) |
| Données personnelles | **Aucune** (métriques techniques, `machine_id`) |
| Conservation | 2 jours (rétention Prometheus) |

## 3. Mesures de sécurité (art. 32)

| Mesure | Mise en œuvre |
|---|---|
| Pseudonymisation | HMAC-SHA256 salé du matricule dès Silver (`spark_jobs/silver/pseudonymisation.py`) ; le sel est dans `.env` uniquement |
| Minimisation | Email, nom, prénom supprimés en Silver ; Gold et Superset ne voient jamais de PII |
| Cloisonnement du stockage | MinIO : `spark_rw` (tous les buckets), `bi_ro` (lecture `gold`), `mlflow_rw` (`mlflow`) — vérifié par `make verif-acces` |
| Cloisonnement des bases | PostgreSQL : une base et un utilisateur par service ; `debezium` en réplication seule |
| Contrôle d'accès applicatif | Superset : `Admin` et `Analyste` (lecture seule, sans SQL Lab) — vérifié par `make verif-roles` |
| Secrets | Uniquement dans `.env` (non versionné) ; `.env.example` sans valeur réelle ; ports liés à `127.0.0.1` |
| Qualité | Great Expectations à l'entrée de Silver, quarantaine avec raison du rejet |
| Traçabilité | Catalogue OpenMetadata : tags PII, propriétaires, lignage Bronze → Silver → Gold |

## 4. Droits des personnes

| Droit | Procédure |
|---|---|
| Accès / rectification | Requête sur la base `maintenance` ; une rectification est propagée par le CDC (événement `u`) jusqu'à Silver et Gold |
| **Effacement (art. 17)** | `make droit-oubli T=<technicien_id>` (`scripts/droit_oubli.sh` + `governance/droit_oubli.py`), détaillé ci-dessous |
| Opposition | Même procédure que l'effacement (aucun traitement ne nécessite la personne) |

### Procédure d'effacement

1. **Registre** `droits_oubli` (base `maintenance`, sans PII, hors CDC) : l'identifiant est inscrit, ce qui empêche
   le chargeur et le service de pannes live de recréer ou de réaffecter le technicien.
2. **Source** : `DELETE` du technicien ; ses interventions passent à `technicien_id = NULL` (`ON DELETE SET NULL`).
3. **Kafka** : Debezium émet l'événement de suppression et un **tombstone** ; la compaction efface les anciens
   enregistrements de la clé (réglage de démo : `segment.ms` 1 min ; production : 7 j).
4. **Silver / Gold (version courante)** : le streaming applique la suppression (MERGE `whenMatchedDelete`) et recalcule le cube.
5. **Fenêtre de maintenance** (streaming arrêté) : `DELETE` dans Bronze et dans les anciennes `logic_version`,
   puis `VACUUM RETAIN 0 HOURS` : les anciens fichiers Parquet (time travel) sont supprimés physiquement.
6. **Vérification** : aucune valeur personnelle (email, matricule) dans le lakehouse ; time travel vers une version
   antérieure impossible ; plus aucun enregistrement de la clé avec des données dans Kafka.

### Limites assumées

- `technicien_id` reste dans l'historique brut des interventions (Bronze `cdc_interventions`) : c'est une clé
  technique qui ne pointe plus vers personne (Postgres, Kafka, Silver et Gold ne contiennent plus la correspondance),
  donc une donnée devenue anonyme.
- `VACUUM RETAIN 0 HOURS` supprime aussi le time travel des **autres** lignes des tables traitées : c'est pourquoi la
  procédure est faite streaming arrêté, et seulement sur les tables qui contenaient la personne.
- Un tombstone reste visible dans Kafka pendant `delete.retention.ms` (1 min en démo, 24 h en production) ; il ne
  contient que la clé.
- Les sauvegardes éventuelles (hors périmètre du projet) devraient suivre la même procédure ou expirer.
