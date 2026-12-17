# Guide Phase 7 : gouvernance, RGPD et sécurité

> Pour : Haitam (OpenMetadata), Rim (droit à l'oubli), Chouaib (rôles et accès), et tout le trinôme.
> Réalisé par : Haitam avec un assistant de code (tâches prévues pour Rim et Chouaib).

## 1. L'idée en une phrase

Savoir **ce qu'on a** (catalogue OpenMetadata), **qui peut y toucher** (rôles Superset, comptes MinIO) et pouvoir **effacer une
personne partout**, y compris dans un système Kappa qui, par principe, garde tout (journal Kafka, archive Bronze, time travel Delta).

## 2. Exemple concret

Le technicien no 7 demande l'effacement de ses données (RGPD, article 17). `make droit-oubli T=7` :

1. l'inscrit dans le registre `droits_oubli` et le supprime de Postgres : ses 114 interventions passent à « technicien inconnu » ;
2. Debezium publie la suppression et un **tombstone** ; 2 min 30 plus tard, il a disparu de Silver et du cube Gold ;
3. le streaming est arrêté, le job Spark supprime ses 4 lignes brutes de Bronze, puis `VACUUM RETAIN 0 HOURS` détruit les anciens
   fichiers : `versionAsOf 0` ne peut plus le relire ;
4. la compaction Kafka ne laisse plus que des tombstones pour sa clé ;
5. le contrôle cherche son email, son matricule et le hash de son matricule partout : 0 résultat.

Le lendemain, le chargeur de la base relancé annonce « 23 techniciens (1 effacé) » : il ne le recrée pas.

## 3. Le schéma

```mermaid
flowchart LR
  subgraph Effacement["make droit-oubli T=7"]
    PG[(Postgres<br/>DELETE + registre droits_oubli)] -->|Debezium : d + tombstone| K[[Kafka<br/>topic compacté]]
    K -->|streaming : MERGE delete| S[Silver techniciens]
    S --> G[Gold dim_technicien<br/>cube recalculé]
    J[droit_oubli.py<br/>streaming arrêté] -->|DELETE| B[Bronze cdc_techniciens]
    J -->|VACUUM RETAIN 0 HOURS| B & S & G
    K -->|compaction| K
  end
  subgraph Catalogue["OpenMetadata (profil governance)"]
    DL[Connecteur Delta Lake<br/>_delta_log sur MinIO] --> OM[(Catalogue)]
    PGC[Connecteur PostgreSQL] --> OM
    API[API REST : tags PII, glossaire,<br/>propriétaires, lignage] --> OM
  end
```

## 4. Les trois volets

### Droit à l'oubli (`scripts/droit_oubli.sh` + `governance/droit_oubli.py`)

- **Pourquoi un registre ?** Le chargeur de la base est idempotent et relancé à chaque démarrage : sans registre, il recréerait le
  technicien. Le registre ne contient que l'identifiant et la date.
- **Pourquoi arrêter le streaming ?** `VACUUM RETAIN 0 HOURS` supprime des fichiers qu'un lecteur pourrait être en train de lire.
  Delta l'interdit par défaut ; on lève l'interdiction pour une seule session, sans écrivain concurrent.
- **Pourquoi le tombstone reste-t-il dans Bronze ?** Il ne contient que la clé, aucune donnée personnelle, et Bronze doit rester une
  copie exacte des offsets Kafka (`make verif-bronze`).

### Rôles et accès

- Superset : `Admin` et `Analyste` (`superset/roles.py`). L'analyste lit le tableau de bord et les 4 jeux de données Gold, mais ne
  peut rien créer ni modifier, et n'a pas SQL Lab.
- MinIO : `spark_rw` partout (seul sur `bronze`), `bi_ro` en lecture sur `gold`, `mlflow_rw` sur `mlflow`.
- Registre des traitements : `governance/registre_rgpd.md`.

### Catalogue OpenMetadata

- Lancé **seul** (`make governance` arrête d'abord `full`) : serveur 1.6.8, OpenSearch (tas 512 Mo), métadonnées dans notre Postgres.
- Connecteur **Delta Lake natif** : 23 tables sur 4 buckets, avec colonnes et partitions, lues dans le `_delta_log` (pas les Parquet).
- Base source PostgreSQL : colonnes `matricule`, `nom`, `prenom`, `email` taguées `PII.Sensitive`.
- Glossaire (MTBF, MTTR, Disponibilité…) relié aux colonnes des KPI ; 3 équipes propriétaires ; 15 arêtes de lignage.

## 5. Lancer

```bash
make droit-oubli T=7     # ≈ 8 min (propagation CDC, purge Spark, compaction Kafka) — profil full démarré
make verif-acces         # matrice MinIO, 18 cas
make verif-roles         # rôle Analyste, 6 cas

make governance          # arrête full, démarre OpenSearch + migration + serveur OpenMetadata (≈ 2 min)
make demo-governance     # ingestion + enrichissement (≈ 1 min), relançable
make verif-governance    # contrôle du catalogue par l'API
make up-full             # retour au profil full (arrête OpenMetadata)
```

## 6. Démontrer (5 minutes)

1. Superset avec le compte `analyste` : le tableau de bord s'affiche, mais pas de bouton d'édition ni de SQL Lab.
2. `make verif-acces` : `bi_ro` refusé sur `bronze`, lecture seule sur `gold`.
3. Le journal de `make droit-oubli` préparé à l'avance (8 min, trop long en direct) : montrer les étapes et le résultat
   « 0 ligne contenant une valeur personnelle », le time travel en échec, puis le registre `droits_oubli` dans Postgres.
4. OpenMetadata (http://localhost:8585) : la table `techniciens` de la source et ses tags PII, puis le **lignage** de
   `silver.techniciens` (source → Bronze → Silver → Gold, et la colonne `valeur_brute` → `matricule_hash`), puis le glossaire
   (MTBF relié à `gold.kpi_machine.mtbf_h`).

## 7. Questions probables du jury

**1. Kappa garde tout dans le journal. Comment pouvez-vous effacer quelqu'un ?**
Les topics capteurs (rétention infinie) ne contiennent aucune donnée personnelle, seulement `machine_id`. Les données personnelles ne
sont que dans le topic CDC des techniciens, qui est **compacté** : un tombstone suivi de la compaction supprime tout l'historique de
la clé. Dans le lakehouse, on supprime dans Bronze et dans les anciennes versions, puis `VACUUM` détruit les fichiers du time travel.

**2. Le time travel de Delta ne contredit-il pas le RGPD ?**
Si, tant qu'on ne fait pas `VACUUM` : un `DELETE` Delta n'écrit qu'une nouvelle version, les anciens fichiers restent lisibles.
C'est pourquoi la procédure fait `VACUUM RETAIN 0 HOURS`, et le vérifie : la lecture `versionAsOf 0` échoue. En production, on
garderait une rétention courte (7 jours) et la procédure ferait l'effacement physique à la demande.

**3. Le hash du matricule n'est-il pas encore une donnée personnelle ?**
Si : c'est une donnée **pseudonymisée**, toujours personnelle au sens du RGPD tant que le sel existe. C'est pour cela que le droit à
l'oubli supprime aussi `matricule_hash` de Silver et Gold, et que le contrôle recherche le hash, pas seulement la valeur en clair.

**4. Pourquoi OpenMetadata n'est-il pas dans `full` ?**
Budget mémoire : serveur et OpenSearch demandent ≈ 2,75 Go de limites ; `full` est déjà à 10,98 Go sur 11. Le catalogue n'a pas
besoin d'être en ligne en permanence : on ingère les métadonnées à la demande, le profil `governance` tourne seul (≈ 2,6 Go mesurés).

**5. Pourquoi le connecteur Delta Lake natif plutôt que Datalake/S3 ?**
Le connecteur Datalake lit les fichiers Parquet un par un : il verrait des centaines de fichiers, y compris des fichiers supprimés
logiquement, et le `_delta_log`. Le connecteur Delta lit le journal de transactions : une table = un dossier, avec le schéma courant
et les partitions. Nous avons seulement dû l'empêcher de lire toutes les données pour trouver les colonnes (schéma seul).
