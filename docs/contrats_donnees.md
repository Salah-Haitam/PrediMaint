# Contrats de données : sources capteurs et pannes

> Ce que produisent les générateurs de la Phase 1, et ce que les tâches suivantes peuvent en attendre.
> Destinataires : **Chouaib** (schéma Postgres et chargement des interventions) et **Rim** (Bronze en streaming).
> Responsable : Haitam SALAH-EDDINE. Toute modification de ce contrat passe par une PR relue par les deux.

## 0. Vue d'ensemble

| Producteur | Sortie | Consommateur |
|---|---|---|
| `generer_historique.py` | `/data/historique/capteurs/*.parquet` | `history_to_kafka.py` → topic **`iot.sensors.history`** → Bronze (Rim) |
| `generer_historique.py` | `/data/historique/pannes.parquet` | script de chargement des interventions (Chouaib) |
| `generer_historique.py` | `/data/referentiel/machines.parquet` | table `machines` de la base maintenance (Chouaib) |
| `simulateur_iot.py` | topic **`iot.sensors.raw`** | Bronze (Rim) |
| `simulateur_iot.py` | `/data/live/pannes_live.jsonl` | service d'insertion des interventions live dans Postgres, donc CDC (Chouaib, §4) |

- `/data` est le dossier `./data` du dépôt. Il n'est **pas versionné** : chaque membre le régénère avec `make generate-data`.
- Ce dossier est monté **en lecture seule** sur `/data` dans les conteneurs Spark (`spark-worker`, `spark-client`).
- **Reproductibilité** : avec les paramètres par défaut (`--seed 42 --fin 2026-12-01`), tout le monde obtient des fichiers
  **identiques à l'octet près** (vérifié par md5). On ne change donc pas la seed sans prévenir le trinôme.

---

## 1. Messages capteurs : topics `iot.sensors.history` et `iot.sensors.raw`

Les **deux topics ont exactement le même format**. Seule leur origine diffère (historique rejoué ou simulateur temps réel).

| Élément Kafka | Valeur |
|---|---|
| Clé | `machine_id` en UTF-8 (ex. `M-042`). Une machine = une partition, donc les relevés sont **ordonnés par machine**. |
| Valeur | JSON compact UTF-8 (schéma ci-dessous) |
| Compression | lz4 |
| Partitions | 3 par topic |
| Rétention | infinie (`retention.ms=-1`) : journal de référence du rejeu Kappa |

### Schéma JSON (version 1)

```json
{"schema_version":1,"event_id":"M-003-1757203183335","machine_id":"M-003","event_ts":"2025-09-06T23:59:43.335Z","temperature_c":53.03,"vibration_mm_s":1.871,"pression_bar":6.05,"vitesse_tr_min":1424.7}
```

| Champ | Type JSON | Type Spark conseillé | Description |
|---|---|---|---|
| `schema_version` | entier | `int` | version du format, `1` aujourd'hui |
| `event_id` | chaîne | `string` | `<machine_id>-<epoch_ms>` ; **clé de déduplication** |
| `machine_id` | chaîne | `string` | `M-001` à `M-100` (référentiel) |
| `event_ts` | chaîne | `timestamp` | ISO 8601 UTC en millisecondes : `yyyy-MM-dd'T'HH:mm:ss.SSS'Z'` |
| `temperature_c` | nombre ou `null` | `double` | température, en °C |
| `vibration_mm_s` | nombre ou `null` | `double` | vibration, en mm/s |
| `pression_bar` | nombre ou `null` | `double` | pression, en bar (la valeur nominale dépend du type de machine) |
| `vitesse_tr_min` | nombre ou `null` | `double` | vitesse de rotation, en tr/min |

- Les champs **valant null sont présents** dans le JSON (`"pression_bar":null`), jamais omis.
- Les quelques centaines de premiers messages de `iot.sensors.raw` (tests du 16/12/2026) ont des espaces après `:` et `,`.
  Ce sont des JSON valides : il faut les lire avec un **parseur JSON** (`from_json`), jamais en comparant des chaînes.

### Valeurs nominales (machine en bon état)

| Type | Température (°C) | Vibration (mm/s) | Pression (bar) | Vitesse (tr/min) |
|---|---|---|---|---|
| presse | 65 | 2,8 | 180 | 900 |
| compresseur | 80 | 3,5 | 8 | 2950 |
| pompe | 55 | 2,0 | 6 | 1450 |
| convoyeur | 45 | 1,5 | 2 | 300 |

Ces valeurs sont modulées par un cycle jour/nuit (±2 °C, ±1 % de vitesse) et un bruit de mesure.
Une plage « physiquement possible » utilisable par Great Expectations :

| Capteur | Plage |
|---|---|
| température | 0 à 200 °C |
| vibration | 0 à 50 mm/s |
| pression | 0 à 300 bar |
| vitesse | 0 à 5000 tr/min |

### Anomalies VOLONTAIRES (environ 0,2 % des lignes) : à traiter en Silver
| Type | Exemple | Traitement attendu en Silver |
|---|---|---|
| Valeur manquante | `"vibration_mm_s":null` | quarantaine (ou règle documentée) |
| Hors plage | `"temperature_c":999.0`, vibration `-1`, pression `-5`, vitesse `-100` | quarantaine |
| Doublon | même message envoyé deux fois (même `event_id`) | déduplication sur `event_id` |
| Machine inconnue | `"machine_id":"M-999"` | quarantaine (absente du référentiel) |

Historique par défaut : 3 230 valeurs manquantes, 3 230 hors plage, 3 226 doublons et 3 223 machines inconnues
(voir `/data/historique/manifest.json`).

### Recommandations pour Bronze (Rim)
- Lire les **deux** topics. La colonne `source` contient le nom du topic (`iot.sensors.history` ou `iot.sensors.raw`).
- Garder la valeur brute (`value` en chaîne) **sans perte**. Le parsing et le typage se font en Silver.
- Garder aussi `topic`, `partition`, `offset` et `timestamp` Kafka : c'est utile pour tracer le rejeu.
- L'historique couvre **2025-09-07 → 2026-12-01** (±30 s de gigue autour des bornes), avant le flux live. Le rejeu de l'historique doit
  être terminé **avant** que le watermark de Gold avance sur le live (décision de la section 3 de `CONTEXTE_PROJET.md`).
- Le dernier relevé de l'historique date du 30/11/2026, alors que le live commence au moment où le simulateur démarre.
  Le trou entre les deux est normal.

---

## 2. Référentiel machines : `/data/referentiel/machines.parquet`

100 lignes, une par machine.

| Colonne | Type Parquet | Exemple | Description |
|---|---|---|---|
| `machine_id` | string | `M-001` | **clé primaire**, identique dans tous les flux |
| `type_machine` | string | `compresseur` | `presse`, `compresseur`, `pompe` ou `convoyeur` |
| `site` | string | `CASABLANCA` | `CASABLANCA`, `TANGER` ou `KENITRA` |
| `ligne` | string | `CAS-L1` | ligne de production (`<3 lettres du site>-L<1..3>`) |
| `date_mise_en_service` | date | `2022-06-01` | les machines anciennes tombent plus souvent en panne |

> **Pour Chouaib** : ce fichier est une **proposition** pour alimenter la table `machines`. Tu restes libre du schéma
> (colonnes en plus, noms SQL), mais **`machine_id` doit garder exactement ces valeurs**, sinon la jointure avec les capteurs
> ne fonctionnera pas.

---

## 3. Pannes historiques : `/data/historique/pannes.parquet`

1 370 pannes avec les paramètres par défaut. Elles servent à créer les **interventions correctives** dans la base maintenance.
Elles servent aussi, indirectement, de **vérité terrain** pour le label ML (panne dans les 24 h).

| Colonne | Type Parquet | Exemple | Description |
|---|---|---|---|
| `panne_id` | string | `P-M-009-001` | identifiant unique : `P-<machine_id>-<n° d'ordre>` |
| `machine_id` | string | `M-009` | → `machines.machine_id` |
| `date_panne` | timestamp (ms, UTC) | `2026-10-22 22:37:43.249Z` | début de l'arrêt |
| `type_panne` | string | `roulement` | `surchauffe`, `roulement`, `fuite_hydraulique` ou `electrique` |
| `duree_arret_min` | int64 | `182` | durée de la réparation ; la machine n'émet **aucun relevé** pendant `[date_panne, date_panne + durée)` |

Pour l'intervention corrective, on peut prendre comme date de début `date_panne` et comme date de fin
`date_panne + duree_arret_min`. Ces durées donnent directement le **MTTR**, et les écarts entre pannes donnent le **MTBF**.

Ce que **ne** contient **pas** ce fichier (à définir par Chouaib) :
- le technicien affecté ;
- les pièces remplacées ;
- le coût ;
- les interventions **préventives**.

Ces données sont à générer dans son script de chargement, avec la même seed s'il est aléatoire.

### Signatures de dégradation (pour comprendre les données)

Avant chaque panne, les capteurs dérivent pendant 24 à 72 h (1 à 6 h pour 15 % de pannes « soudaines »). La dérive est d'abord lente,
puis rapide.

| Type de panne | Capteur principal | Capteurs secondaires |
|---|---|---|
| surchauffe | température jusqu'à +25 °C | vibration +30 % |
| roulement | vibration jusqu'à ×3,5, avec des pics | température +6 °C |
| fuite_hydraulique | pression jusqu'à −35 % | vitesse −4 %, température +3 °C |
| electrique | vitesse instable (bruit ×6 %) | température +5 °C, vibration +40 % |

Environ **3,05 %** des relevés sont situés dans les 24 h avant une panne. Ce sont les **positifs** de la classification, d'où des
classes déséquilibrées.

---

## 4. Pannes live : `/data/live/pannes_live.jsonl`

Le simulateur écrit une ligne JSON par panne survenue pendant la démo. Les champs sont les mêmes que dans `pannes.parquet`, avec deux différences :
- `date_panne` est une chaîne ISO 8601 UTC ;
- `panne_id` est de la forme `PL-<machine_id>-<epoch_s>`.

```json
{"panne_id":"PL-M-002-1797434011","machine_id":"M-002","date_panne":"2026-12-16T15:13:31.464Z","type_panne":"fuite_hydraulique","duree_arret_min":2}
```

### Décision : chaque panne live crée une intervention corrective dans Postgres (tâche de Chouaib)

**Décidé le 16/12/2026 par le trinôme.** Pendant la démo, toute panne générée par le simulateur doit créer une **intervention
corrective** dans la base `maintenance`. L'insertion passe alors **en direct par le CDC Debezium** (Postgres → `maintenance.public.interventions`
→ Bronze). C'est la démonstration la plus parlante du CDC.

| Élément | Valeur |
|---|---|
| Responsable | **Chouaib IKTACHE** (tâche « Schéma Postgres + connecteur Debezium ») |
| Relecteur | Rim ZAKI |
| Entrée | `/data/live/pannes_live.jsonl`, une ligne JSON par panne (format ci-dessus), ajoutée par le simulateur |
| Sortie | un `INSERT` dans la table des interventions : type corrective, machine, date de début = `date_panne`, date de fin = `date_panne + duree_arret_min` |

Recommandations, à valider par Chouaib :
- Un **petit service séparé** (par exemple `intervention-writer`, profil `ingestion`) lit le fichier en continu, à la manière de `tail -f`,
  et insère avec le compte `maintenance_app`. Le simulateur reste ainsi indépendant du schéma SQL et sans identifiants Postgres.
- **Idempotence** : utiliser `panne_id` comme clé unique, par exemple avec `INSERT ... ON CONFLICT DO NOTHING`. Un redémarrage du
  service qui relit le fichier ne crée alors aucun doublon.
- Le technicien, les pièces et le coût de l'intervention sont tirés par le script de Chouaib, avec les mêmes règles que pour les
  interventions historiques.
- Le format de `pannes_live.jsonl` est **figé par ce contrat**. Un champ supplémentaire nécessaire passe par une PR sur ce document.

---

## 5. Commandes utiles

| Commande | Effet |
|---|---|
| `make generate-data` | génère le Parquet (environ 7 s), puis le rejoue dans `iot.sensors.history` (environ 15 s) |
| `make generate-history ARGS="--nb-machines 10 --jours 30 --sortie /data/_test"` | génère un petit jeu de test |
| `make load-history ARGS=--force` | recharge l'historique dans Kafka (**crée des doublons** : réservé aux tests) |
| `make simulator` / `make simulator-stop` | démarre ou arrête le flux temps réel |
| `make kafka-offsets` | nombre de messages par partition |
| `make kafka-sample T=iot.sensors.history` | affiche 3 messages |

---

## 6. Messages CDC : topics `maintenance.public.*` (Debezium)

| Élément Kafka | Valeur |
|---|---|
| Clé | JSON de la clé primaire, ex. `{"technicien_id":1}`, `{"intervention_id":2881}`, `{"machine_id":"M-001"}` |
| Valeur | enveloppe Debezium en JSON sans schéma, ou `null` (tombstone, après une suppression) |

```json
{"before":null,
 "after":{"technicien_id":1,"matricule":"TEC-10037","nom":"Lahlou","prenom":"Imane","email":"...","site":"CASABLANCA","updated_at":"2026-12-16T15:40:02.850486Z"},
 "source":{"connector":"postgresql","db":"maintenance","table":"techniciens","lsn":46172584,"ts_ms":1797435603450,"snapshot":"first_in_data_collection"},
 "op":"r","ts_ms":1797435603570}
```

### Champs de l'enveloppe

| Champ | Signification |
|---|---|
| `op` | `r` = lecture du snapshot initial, `c` = création, `u` = mise à jour, `d` = suppression (`after` vaut alors null) |
| `after` | ligne après la modification ; `before` n'est rempli que pour les suppressions (replica identity par défaut) |
| `source.lsn` | position de la modification dans le journal Postgres ; **ordre** des événements d'une même clé |

### Encodage des types SQL

| Type SQL | Encodage JSON |
|---|---|
| `TIMESTAMPTZ` | chaîne ISO 8601 UTC |
| `DATE` | entier = nombre de jours depuis le 1970-01-01 (ex. `date_mise_en_service`) |
| `NUMERIC` | nombre (`decimal.handling.mode=double`) |

### Schéma des tables
Voir `data_generator/schema_maintenance.sql`.
