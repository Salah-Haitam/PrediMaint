# Guide Phase 1 : faire entrer les données (générateurs, CDC, Bronze)

> Pour : Rim (Bronze, ingestion), Chouaib (base maintenance, Debezium) et tout le trinôme.
> Réalisé par : Haitam (générateurs), puis Haitam avec un assistant de code (CDC et Bronze, initialement prévus pour Chouaib et Rim).

## 1. L'idée en une phrase

On fait arriver **toutes** les données dans un seul « journal » (Kafka). On recopie ce journal tel quel, sans rien perdre, dans des
tables Delta : c'est la couche **Bronze**.

## 2. Les trois sources, expliquées simplement

| Source | C'est quoi ? | Comment elle arrive dans Kafka |
|---|---|---|
| Historique des capteurs | 450 jours de mesures (température, vibration, pression, vitesse) de 100 machines, soit 6,5 millions de lignes | Un fichier Parquet, rejoué par un job Spark dans `iot.sensors.history` |
| Capteurs temps réel | Le simulateur envoie une mesure par machine toutes les 5 s | Directement dans `iot.sensors.raw` |
| Base maintenance (GMAO) | Machines, techniciens, pièces, interventions dans PostgreSQL | **CDC** : Debezium lit le journal interne de Postgres (le WAL) et publie chaque INSERT, UPDATE et DELETE dans `maintenance.public.<table>` |

**Exemple concret (CDC en direct).**
1. Le simulateur fait tomber la machine M-014 en panne (surchauffe).
2. Il écrit la panne dans `data/live/pannes_live.jsonl`.
3. Le service `intervention-writer` lit cette ligne et fait un `INSERT` dans la table `interventions` (statut `en_cours`).
4. Debezium voit l'INSERT et publie un message `"op":"c"` dans `maintenance.public.interventions`.
5. Bronze l'enregistre dans `bronze/cdc_interventions`.
6. Deux minutes plus tard, la réparation est finie : un `UPDATE` (statut `terminee`) produit un message `"op":"u"`.

## 3. Schéma

```mermaid
flowchart LR
  PQ["Parquet historique<br/>6,5 M lignes"] -- "Spark batch" --> H[["iot.sensors.history"]]
  SIM["Simulateur IoT"] --> R[["iot.sensors.raw"]]
  SIM -- "pannes_live.jsonl" --> W["intervention-writer"]
  W -- "INSERT / UPDATE" --> PG[("PostgreSQL<br/>maintenance")]
  PG -- "WAL logique<br/>slot predimaint_slot" --> DBZ["Debezium<br/>(Kafka Connect)"]
  DBZ --> C[["maintenance.public.*<br/>(4 topics)"]]
  H --> APP["Application Spark streaming<br/>(UNE seule)"]
  R --> APP
  C --> APP
  APP --> B[("Bronze Delta<br/>6 tables")]
```

## 4. Ce que contient une ligne Bronze

| Colonne | Exemple | Pourquoi |
|---|---|---|
| `valeur_brute` | `{"schema_version":1,"machine_id":"M-003",...}` | le message **exact** reçu, sans transformation |
| `kafka_key` | `M-003` | la clé Kafka |
| `topic`, `partition`, `offset` | `iot.sensors.history`, 1, 42 | l'adresse unique du message dans Kafka (traçabilité, déduplication) |
| `kafka_timestamp` | `2026-12-16 15:12:16` | moment où Kafka a reçu le message |
| `ingestion_ts` | `2026-12-16 15:42:01` | moment où Bronze l'a écrit |
| `source` | `iot.sensors.history` | d'où vient la ligne |
| `logic_version` | `1` | version de Bronze (fixe : Bronze n'a pas de logique métier) |

Il y a une table par source : `capteurs_history`, `capteurs_raw`, `cdc_machines`, `cdc_techniciens`, `cdc_pieces`, `cdc_interventions`.

## 5. Lancer

```bash
make up                  # socle : Postgres, Kafka, MinIO, Spark
make generate-data       # historique Parquet + rejeu dans Kafka (environ 30 s)
make ingestion           # Debezium + chargement de la base + connecteur + simulateur + pannes live
make streaming           # application Spark streaming (Bronze)
make verif-bronze        # test : Bronze = Kafka (ni perte ni doublon)
```

Commandes utiles :

| Commande | Effet |
|---|---|
| `make cdc-status` | état du connecteur et du slot de réplication |
| `make cdc-reset` puis `make cdc-register` | repartir de zéro côté CDC |
| `make kafka-sample T=maintenance.public.interventions` | voir des événements CDC |

## 6. Démontrer (2 minutes)

1. **CDC en direct** : `make logs S=intervention-writer` montre une ligne `[INSERT] PL-M-...`.
   Ensuite, `make kafka-sample T=maintenance.public.interventions` montre l'enveloppe Debezium (`before`, `after`, `op`).
2. Modifier une ligne à la main dans Postgres. Par exemple :
   ```sql
   UPDATE machines SET ligne = 'CAS-L2' WHERE machine_id = 'M-001';
   ```
   Un événement `"op":"u"` apparaît dans `maintenance.public.machines` en moins d'une seconde.
3. **Pas de perte** : `make verif-bronze` affiche `OK` partout, et pour l'historique 6 457 773 messages = 6 457 773 lignes Bronze.

## 7. Questions probables du jury

**1. Pourquoi faire passer l'historique par Kafka plutôt que de le lire directement ?**
C'est le principe de Kappa : un seul chemin. Bronze et Silver ne lisent que Kafka. Pour retraiter tout l'historique, il suffit de
relire Kafka depuis le début. Il n'y a jamais de second code « batch » à maintenir.

**2. Qu'est-ce qu'un slot de réplication et pourquoi `make cdc-reset` le supprime-t-il ?**
C'est un marque-page que Postgres garde pour Debezium. Postgres conserve tout le journal (WAL) que Debezium n'a pas encore lu.
Si le connecteur est supprimé mais pas le slot, le WAL s'accumule et le disque finit par se remplir. Le reset supprime donc le
connecteur, ses offsets **et** le slot.

**3. Comment garantissez-vous qu'il n'y a ni perte ni doublon dans Bronze ?**
- Le checkpoint Spark mémorise les offsets Kafka déjà traités.
- L'écriture Delta utilise `txnAppId` et `txnVersion` : si un micro-batch est rejoué après un crash, Delta reconnaît qu'il est déjà
  écrit et l'ignore (« exactly-once »).
- Le test `make verif-bronze` compare les couples (partition, offset) entre Kafka et Bronze.

**4. Pourquoi ne pas nettoyer les données dès Bronze ?**
Bronze est l'archive fidèle de ce qui a été reçu. Si une règle de nettoyage est fausse, on peut toujours recalculer à partir du brut.
Les anomalies volontaires (0,2 %) sont donc encore présentes ici ; elles seront filtrées en Silver.

**5. Le mot de passe de Debezium est-il dans la configuration du connecteur ?**
Non. Le JSON versionné contient `${env:DEBEZIUM_DB_PASSWORD}`. Kafka Connect résout cette référence depuis sa variable
d'environnement, elle-même alimentée par le fichier `.env`, qui n'est pas versionné. Le compte `debezium` n'a que le droit de
réplication et la lecture (`SELECT`) : il ne peut pas écrire dans la base.
