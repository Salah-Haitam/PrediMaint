---
title: "PrediMaint"
subtitle: "Plateforme décisionnelle Big Data pour la maintenance prédictive"
module: "Module Processus Décisionnel Big Data"
ecole: "EMSI — École Marocaine des Sciences de l'Ingénieur"
author:
  - Rim ZAKI
  - Chouaib IKTACHE
  - Haitam SALAH-EDDINE
date: "Décembre 2026"
lang: fr
---

# Résumé

PrediMaint est une plateforme décisionnelle de bout en bout. Elle prédit les pannes de machines industrielles 24 heures à
l'avance et suit les indicateurs de maintenance : MTBF, MTTR, disponibilité, coûts.

Les données circulent par deux voies :

- les relevés de capteurs : 6,5 millions de relevés historiques et un flux temps réel ;
- la base de gestion de maintenance (GMAO), capturée en continu par CDC.

Toutes ces données passent par un **journal Kafka unique** : c'est une **architecture Kappa**. Elles traversent un lakehouse
**Delta Lake** organisé en médaillon (Bronze, Silver, Gold). Les briques du pipeline sont les suivantes :

- **Great Expectations** contrôle les données à l'entrée de Silver ;
- un **cube Spark SQL** (`CUBE` / `ROLLUP`) produit les indicateurs ;
- deux modèles **Spark MLlib**, comparés à une règle de référence, prédisent les pannes ;
- **Airflow** et **MLflow** orchestrent et versionnent la chaîne d'apprentissage ;
- **Superset** et **Grafana** restituent les résultats ;
- **OpenMetadata** catalogue les données.

Le rejeu Kappa a été démontré : changer une règle de qualité reconstruit Silver et Gold depuis l'offset 0 de Kafka.
Le modèle retenu (Gradient-Boosted Trees) atteint, sur une période de test postérieure à l'entraînement :

- une AUC de 0,93 ;
- un F1 de 0,78, contre 0,61 pour la règle de référence.

Le droit à l'oubli est appliqué de bout en bout : base source, journal Kafka, trois couches Delta et historique des versions.
L'ensemble tourne en local sous Docker Compose, dans un budget mémoire de 11 Go.

\newpage

# 1. Problématique

## 1.1 Contexte métier

Dans une usine, une panne non prévue coûte beaucoup plus cher qu'une intervention planifiée : arrêt de ligne, pièces
commandées en urgence, heures supplémentaires. La maintenance préventive classique, à intervalles fixes, remplace des pièces
encore saines et ne voit pas les dégradations rapides.

La **maintenance prédictive** surveille l'état réel des machines par leurs capteurs : température, vibration, pression et vitesse
de rotation. Elle intervient quand une dérive annonce une panne.

## 1.2 Question prédictive et indicateurs

- **Question** : *la machine va-t-elle tomber en panne dans les prochaines 24 heures ?* (classification binaire, une prédiction par
  machine et par heure).
- **Indicateurs de décision**, par machine, ligne et site :

| Indicateur | Définition retenue |
|---|---|
| Taux de pannes | nombre de pannes (interventions correctives) par mois d'observation |
| MTTR | temps moyen de réparation = heures d'arrêt / nombre de pannes |
| MTBF | temps moyen entre pannes = (heures observées − heures d'arrêt) / nombre de pannes |
| Disponibilité | (heures observées − heures d'arrêt) / heures observées |
| Coût des interventions | main-d'œuvre (250 MAD/h) + pièces, correctif et préventif |

Le tableau de bord métier répond à trois questions :

- *où* les pannes se concentrent ;
- *combien* elles coûtent ;
- *quelles machines* sont à risque demain.

## 1.3 Données

Aucun jeu de données public ne réunit, sur les mêmes machines, des capteurs à haute fréquence, une GMAO et des pannes datées.
Nous avons donc écrit un **générateur déterministe** (graine fixe : chaque membre obtient exactement les mêmes données, vérifié
par empreinte md5), réaliste et paramétrable :

| Élément | Valeur |
|---|---|
| Parc | 100 machines, 4 types, 3 sites, 9 lignes |
| Historique | 450 jours, un relevé toutes les 10 minutes : **6 457 773 relevés** |
| Pannes | 1 370 (loi de Weibull ; MTBF dépendant du type et de l'âge) |
| Dégradation | dérive quadratique de 24 à 72 h avant la panne ; 15 % de pannes quasi soudaines (1 à 6 h) |
| Anomalies volontaires | 0,2 % : valeurs manquantes, hors plage, doublons, machine inconnue |
| GMAO (PostgreSQL) | machines, techniciens (données personnelles), pièces, ≈ 2 900 interventions |
| Temps réel | simulateur : 100 machines, un relevé toutes les 5 s (≈ 20 messages/s), ≈ 6 pannes/h |

Le volume (6,5 millions de relevés, 1 million d'heures-machine pour le ML) justifie un traitement distribué. Le projet a
à la fois une dimension **batch** (historique, entraînement nocturne) et une dimension **temps réel** (capteurs, CDC).

**Limite assumée** : le modèle apprend des signatures que nous avons nous-mêmes programmées. Ses scores mesurent la qualité de la
chaîne (features sans fuite, découpage temporel, choix du seuil, registre). Ils ne mesurent pas une capacité à prédire de vraies
pannes.

\newpage

# 2. Architecture et justification

## 2.1 Schéma d'ensemble

```mermaid
flowchart LR
  subgraph SRC[Sources]
    PG[(PostgreSQL<br/>GMAO)]
    IOT[Simulateur IoT]
    HIST[Historique Parquet<br/>6,5 M relevés]
  end
  subgraph KAFKA[Journal unique : Kafka KRaft]
    DBZ[Kafka Connect<br/>Debezium]
    TCDC[[maintenance.public.*<br/>compactés]]
    TRAW[[iot.sensors.raw<br/>rétention infinie]]
    THIST[[iot.sensors.history<br/>rétention infinie]]
  end
  subgraph SPARK[Spark Structured Streaming : une application, 6 requêtes]
    BR[Bronze<br/>archive brute]
    GE{Great Expectations<br/>foreachBatch}
    SI[Silver<br/>typé, dédupliqué,<br/>pseudonymisé]
    QU[Quarantaine]
    GO[Gold<br/>cube, KPI, agrégats<br/>watermark ici]
  end
  subgraph USE[Consommation]
    SQL[Spark SQL<br/>CUBE / ROLLUP]
    ML[MLlib + MLflow]
    SUP[Superset]
  end
  subgraph OPS[Exploitation]
    AF[Airflow]
    PROM[Prometheus] --> GRA[Grafana]
    OM[OpenMetadata]
  end
  PG --> DBZ --> TCDC
  IOT --> TRAW
  HIST -- rejeu --> THIST
  TCDC & TRAW & THIST --> BR
  TCDC & TRAW & THIST -- relus depuis l'offset 0 --> GE
  GE -- valide --> SI --> GO
  GE -- invalide --> QU
  GO --> SQL & ML & SUP
  AF -.-> SQL & ML
  SPARK -.-> PROM
  GO -.-> OM
```

Le schéma ci-dessus est une vue simplifiée. Le schéma détaillé (source Mermaid dans `docs/architecture.md`) montre chaque topic,
chaque requête streaming et chaque bucket ; il est reproduit sur une page entière, en paysage, en **annexe C**.

Le lakehouse est stocké en **Delta Lake sur MinIO** (API S3), dans les buckets `bronze`, `silver`, `gold`, `quarantine`,
`checkpoints` et `mlflow`.

## 2.2 Pourquoi Kappa plutôt que Lambda

Nos trois sources sont **nativement événementielles** :

- les capteurs émettent des mesures horodatées ;
- le CDC Debezium transforme chaque `INSERT`, `UPDATE` ou `DELETE` de la GMAO en événement ;
- même l'historique en fichiers Parquet est **rejoué dans Kafka** (topic `iot.sensors.history`, 6,46 millions de messages en 12 s)
  au lieu d'être chargé directement dans le lakehouse.

Tout passe donc par le journal.

Une architecture Lambda aurait demandé d'écrire deux fois la même logique : nettoyage, déduplication, règles de qualité,
agrégats. Une version serait en batch pour l'historique, l'autre en streaming pour le temps réel. C'est le risque principal de Lambda :
deux codes qui divergent, et des chiffres différents selon le chemin. Avec Kappa, il n'existe **qu'une seule logique**, écrite
en Spark Structured Streaming. Même les jobs batch d'Airflow (cube, features) appellent les **mêmes fonctions**.

## 2.3 Ce que nous démontrons : le rejeu

Le rejeu (*reprocessing*) repose sur trois mécanismes.

1. **Version de logique** : chaque sortie porte une colonne `logic_version`. La version courante est dans le fichier
   `spark_jobs/LOGIC_VERSION`.
2. **Checkpoints versionnés** : `s3a://checkpoints/<requête>/v<LOGIC_VERSION>/`. Une nouvelle version utilise un checkpoint vide,
   donc Spark relit vraiment Kafka depuis l'offset 0. Avec le même checkpoint, `startingOffsets=earliest` serait ignoré.
3. **Silver et Gold relisent Kafka, pas Bronze**. Bronze est l'archive brute, en version fixe, jamais rejouée.

Démonstration (`make replay`) :

- en v1, un relevé dont un capteur est muet part en quarantaine ;
- en v2, il est conservé s'il ne manque **qu'un** capteur (nouvelle colonne `nb_capteurs_manquants`, ajoutée par évolution de
  schéma Delta) ;
- après le rejeu, Silver passe de 6 444 864 à **6 448 094 relevés** (+ 3 230, exactement le nombre de relevés concernés) ;
- la quarantaine passe de 0,200 % à 0,150 % ;
- Gold est recalculé ;
- le tableau de bord Superset, filtré sur la dernière version, bascule sans aucune modification.

Le rejeu de l'historique complet prend environ 15 minutes.

## 2.4 Limites de Kappa dans notre contexte

| Risque | Notre réponse | Limite restante |
|---|---|---|
| **Rétention** : un message supprimé ne peut plus être rejoué | topics capteurs en `retention.ms=-1` (infinie) ; ils ne contiennent aucune donnée personnelle | le disque grossit sans fin ; en production : *tiered storage* vers S3, ou rétention bornée et point de départ Bronze |
| **Coût du rejeu** | une seule application, 2 cœurs ; ≈ 15 min pour 6,5 M relevés | proportionnel à l'historique ; pendant le rejeu, la nouvelle version est partielle |
| **Topics CDC compactés** : seul le dernier état par clé est gardé | suffisant pour reconstruire les dimensions ; sert aussi au droit à l'oubli | l'historique des modifications d'une ligne (SCD 2) n'est pas rejouable |
| **Un seul broker** | acceptable en local | aucune tolérance aux pannes ; au moins 3 brokers en production |

\newpage

# 3. Choix techniques : ingestion et lakehouse

## 3.1 Kafka et CDC

- **Kafka 3.8 en mode KRaft** : sans Zookeeper. C'est un service de moins (≈ 0,5 Go de RAM) et le seul mode possible dans Kafka 4.
  Les topics sont créés explicitement par `scripts/init.sh` (`auto.create.topics.enable=false`), avec leur rétention :

| Topic | Partitions | Configuration |
|---|---|---|
| `iot.sensors.raw`, `iot.sensors.history` | 3 | `retention.ms=-1`, clé = `machine_id` (ordre garanti par machine) |
| `maintenance.public.{machines, interventions, pieces, techniciens}` | 1 | `cleanup.policy=compact` (réglages de démo : `segment.ms` 1 min ; production : 7 j) |

- **Debezium 2.7** (plugin `pgoutput` natif) :
  - snapshot initial, puis flux continu ;
  - slot de réplication nommé ;
  - le compte `debezium` n'a que `REPLICATION` et `SELECT` ;
  - son mot de passe est résolu depuis l'environnement (`${env:...}`) et n'est jamais écrit dans la configuration versionnée.
- **Pannes live → GMAO** : un petit service transforme chaque panne du simulateur en intervention (`INSERT` « en cours », puis
  `UPDATE` « terminée »). Pendant la démonstration, on voit donc en direct des événements CDC `c` puis `u`.

## 3.2 Une seule application streaming

Toute la chaîne tourne dans **une application Spark** de 6 requêtes. Elle est plafonnée à 2 cœurs, sur un worker qui en a 4.
Les 2 cœurs restants vont aux jobs batch d'Airflow, qui n'attendent donc jamais. Trois applications séparées auraient coûté
trois drivers, soit 3 × 1,5 Go.

| Couche | Requêtes | Rôle |
|---|---|---|
| Bronze | `bronze_capteurs`, `bronze_cdc` | copie brute, + `ingestion_ts`, `source` ; 6 tables Delta |
| Silver | `silver_capteurs`, `silver_cdc` | typage, déduplication, Great Expectations, pseudonymisation, MERGE des dimensions |
| Gold | `gold_mesures_live`, `gold_mesures_historique` | agrégats horaires ; le cube est recalculé après chaque lot CDC |

**Exactly-once** :

- checkpoints Spark ;
- écritures Delta idempotentes (`txnAppId`, `txnVersion = batchId`). L'identifiant est **stocké dans le checkpoint**, pour qu'un
  nouveau checkpoint (rejeu) ait un nouvel identifiant.

**Vérifié** : Bronze = Kafka, couple (partition, offset) par couple (partition, offset), 6 457 773 = 6 457 773, 0 doublon,
0 manquant.

## 3.3 Silver : Great Expectations dans `foreachBatch`

À chaque micro-lot, les règles de `quality/suites.py` sont exécutées par Great Expectations 1.25 :

- contexte éphémère ;
- moteur Spark, donc les métriques sont calculées par le cluster ;
- `unexpected_index_list` : GE renvoie les clés des lignes fautives, règle par règle. On les regroupe dans une colonne
  `raison_rejet`.

Les lignes valides vont dans Silver ; les autres vont dans `s3a://quarantine/capteurs` **avec la raison du rejet**.

| Règle (capteurs) | Rejets mesurés | Anomalies injectées |
|---|---|---|
| valeur hors plage physique | 3 230 | 3 230 |
| doublon d'`event_id` | 3 226 | 3 226 |
| machine absente du référentiel | 3 223 | 3 223 |
| capteur muet (règle v1, assouplie en v2) | 3 230 → 0 | 3 230 |

Le référentiel des machines est relu à chaque lot dans le topic CDC compacté : il vient lui aussi du journal.

La **déduplication est sans état** :

- dans le lot, on garde le premier message ;
- entre lots, on fait une anti-jointure sur Silver, limitée aux partitions des mois présents dans le lot.

Un `dropDuplicates` streaming aurait gardé 6,5 millions de clés en mémoire, ou imposé un watermark qui perdrait les données en
retard.

**Watermark uniquement dans Gold** (10 minutes, fenêtres d'une heure, flux live seulement). Bronze et Silver ne perdent rien.

L'historique arrive machine par machine, donc hors d'ordre à l'échelle du parc. Il est agrégé par une requête séparée, **sans
watermark**, par MERGE de sommes additives : nombre, somme, somme des carrés, min, max. Le résultat est exact quel que soit
l'ordre d'arrivée (vérifié : relevés Gold = relevés Silver ; moyenne et écart-type égaux au recalcul).

\newpage

# 4. Analytics : le cube Spark SQL

Gold contient un **modèle en étoile**, construit en Spark SQL :

- dimensions : `dim_machine`, `dim_technicien` (pseudonymisée), `dim_piece`, `dim_temps` ;
- fait : `fait_interventions` (durée, coûts, indicateur de panne).

À partir de ce modèle :

- **`kpi_machine`** : MTBF, MTTR, disponibilité, taux de pannes et coûts par machine ;
- **`kpi_rollup`** : `ROLLUP(site, ligne, machine_id)`. Les niveaux (1 total, 3 sites, 9 lignes, 100 machines) sont distingués
  par `grouping_id()`. Les KPI agrégés sont **recalculés à partir des sommes** (heures d'arrêt, nombre de pannes), jamais en
  faisant la moyenne de moyennes ;
- **`cube_pannes`** : `CUBE(site, type_machine, type_panne, mois)`. On obtient 16 regroupements, avec le nombre de pannes, le
  MTTR, les heures d'arrêt et les coûts.

Résultats actuels (historique et pannes live) :

| Niveau | MTTR | MTBF | Disponibilité |
|---|---|---|---|
| Parc complet (1 407 pannes) | 3,02 h | 792 h | 99,62 % |

Le contrôle `make verif-gold` vérifie la cohérence :

- total du cube = somme des sites = table de faits ;
- MTTR total = arrêt total / pannes totales ;
- disponibilité entre 0 et 1.

Les tables du cube sont petites (≈ 2 900 interventions). Elles sont **réécrites entièrement** après chaque lot CDC, en quelques
secondes, et le job nocturne d'Airflow appelle la même fonction. Avec des millions d'interventions, il faudrait un MERGE
incrémental par mois.

\newpage

# 5. Machine Learning

## 5.1 Jeu d'apprentissage et features

Une ligne = **une machine pendant une heure** (`gold/features_ml`, 1 077 323 lignes). L'étiquette vaut 1 si une panne corrective
commence dans les 24 heures qui suivent : **3,05 % de positifs**. Deux types d'heures sont exclus :

- celles où la machine est déjà en panne : prédire « panne » pendant une panne n'apprend rien ;
- la première semaine de chaque machine : les fenêtres longues y sont incomplètes.

Features par capteur, toutes calculées sur **l'heure courante et le passé uniquement** (`rowsBetween(-(n-1), 0)`, `lag`, jamais
`lead`) :

- moyenne et écart-type de l'heure ;
- moyennes mobiles sur 6 h et 24 h ;
- écart-type sur 24 h ;
- lags de 1 h et 3 h ;
- tendance sur 6 h ;
- **z-score sur 7 jours** (écart à la normale de la machine).

S'y ajoutent l'âge de la machine, les heures écoulées depuis la dernière panne et le type de machine.

**Test anti-fuite** : on recalcule les features en coupant les données à une date donnée, puis on les compare aux features
calculées sur tout l'historique. Résultat : 0 différence sur 39 features × 100 machines.

## 5.2 Protocole

| Période | Dates | Usage |
|---|---|---|
| Entraînement | jusqu'au 31/05/2026 | négatifs sous-échantillonnés (30 %) + poids de classe |
| Validation | 02/06 → 31/08/2026 | choix du modèle et du **seuil** (F1 maximal) |
| Test | 02/09 → 30/11/2026 | évaluation finale, utilisée une seule fois |

Le découpage est **temporel**, pas aléatoire. Deux heures voisines d'une même machine se ressemblent : un tirage aléatoire
gonflerait les scores. Un jour d'embargo sépare les périodes, parce que l'étiquette regarde 24 heures en avant.

L'exactitude (*accuracy*) n'est pas un critère : un modèle qui répond toujours « pas de panne » obtient 97 %.

## 5.3 Résultats (période de test)

| Modèle | AUC ROC | AUC PR | F1 | Précision | Rappel |
|---|---|---|---|---|---|
| Référence : z-score vibration 7 j ≥ 2,71 | 0,838 | 0,473 | 0,607 | 0,660 | 0,562 |
| Régression logistique (MLlib) | 0,926 | 0,785 | 0,764 | 0,817 | 0,717 |
| **Gradient-Boosted Trees (MLlib, champion)** | **0,929** | 0,778 | **0,777** | 0,807 | 0,748 |

Après réentraînement par Airflow, le champion actuel (version 4, promue par l'exécution nocturne du 18/12) obtient sur le test un F1 de 0,775 et une AUC de 0,930.

- Les deux modèles MLlib battent nettement la règle de référence (F1 + 0,16 et + 0,17). La référence a elle-même été choisie
  automatiquement comme le meilleur z-score sur la validation.
- Le GBT est retenu pour son **F1 de validation** (0,772), et non pour son score de test.
- Variables les plus importantes du GBT :
  - z-score de vibration (0,25) ;
  - z-score de pression (0,13) ;
  - heures depuis la dernière panne (0,12) ;
  - z-score de température (0,09).

  C'est cohérent avec la physique simulée : une dérive des capteurs précède la panne.
- Les pannes quasi soudaines (15 %) expliquent l'essentiel des faux négatifs : elles ne sont pas prévisibles 24 heures à l'avance.

La matrice de confusion, les importances et tous les paramètres sont journalisés dans MLflow.

## 5.4 MLflow et Model Registry

Le serveur MLflow 2.22 stocke ses métadonnées dans PostgreSQL et ses artefacts dans MinIO. Il fait proxy des artefacts : seul le
serveur détient des identifiants MinIO (compte `mlflow_rw`, limité au bucket `mlflow`).

Chaque entraînement crée une version du modèle `predimaint_panne_24h`. Le scoring charge `models:/predimaint_panne_24h@champion` :
changer de champion ne demande aucune modification de code. Le seuil de décision est porté par un tag de la version.

![MLflow : versions du modèle `predimaint_panne_24h`, tags (seuil, métriques de test, lot) et alias `champion` sur la version 4](../captures/mlflow_registre_champion.png)

\newpage

# 6. MLOps : orchestration Airflow

Le DAG `predimaint_pipeline` s'exécute chaque nuit à 03:00 UTC :

```mermaid
flowchart LR
  Q[controles_qualite<br/>GE sur tables] --> C[gold_cube] --> F[features] --> E[entrainement<br/>3 modèles]
  E --> V[evaluation<br/>règles de promotion] -->|XCom| R[enregistrement<br/>alias champion ?] --> S[scoring<br/>gold/predictions]
```

- **Option A** : l'image Airflow embarque Java 17, `pyspark` 3.5.10 et les mêmes jars que l'image Spark. Elle lance
  `spark-submit` vers le master. Monter le socket Docker (option B) aurait donné un accès root à l'hôte.
- **Contrôles qualité batch** :
  - unicité des événements ;
  - plages physiques ;
  - taux de quarantaine ≤ 1 % ;
  - fraîcheur de Silver < 6 h, ce qui prouve que le streaming tourne.

  Si un contrôle échoue, rien n'est recalculé.
- **Promotion contrôlée**. Une nouvelle version ne devient `champion` que si :
  - son AUC de test est ≥ 0,80 ;
  - son F1 de test est supérieur à celui de la référence ;
  - son F1 de validation est au moins égal à celui du champion actuel, à 0,01 près.

  Sinon, elle est enregistrée avec le tag `non_promu` et la production ne change pas.
- **Robustesse** :
  - 2 reprises par tâche ;
  - une seule tâche à la fois (budget mémoire) ;
  - pas de rattrapage des exécutions passées.

  Testé : un arrêt complet de Docker pendant l'entraînement. Au redémarrage, Airflow a relancé la tâche et l'exécution s'est
  terminée en succès.
- Le streaming reste **hors d'Airflow**. C'est un service permanent, surveillé par son healthcheck et un chien de garde ; Airflow
  orchestre des tâches qui se terminent.

![Airflow : dernière exécution du DAG `predimaint_pipeline`, les 7 tâches en succès](../captures/airflow_dag_graphe.png)

\newpage

# 7. Restitution

## 7.1 Superset (métier)

Superset lit Gold avec **DuckDB embarqué** (extension `delta`), sans serveur SQL supplémentaire. Un serveur Spark Thrift ou Trino
aurait coûté 1 à 2 Go de RAM et des cœurs, que nous n'avions pas. Les tables Gold sont petites.

Le tableau de bord comprend :

- 12 graphiques : KPI globaux, pannes par site, ligne, type et mois, coûts, machines les plus en panne ;
- un compteur « Machines en alerte » et un **Top 10 des machines par risque** : probabilité actuelle de chaque machine (barres),
  avec le seuil d'alerte du champion tracé en ligne ;
- les **machines à risque** : dernière probabilité de panne de chaque machine, issue du modèle champion.

Points d'exploitation :

- **Versionné** : il est construit par l'API REST, exporté en ZIP dans le dépôt et **réimporté automatiquement** au démarrage.
- Testé : base de métadonnées vidée, puis redémarrage ; le tableau de bord est revenu à l'identique (Top 10 compris).
- Les jeux de données sont filtrés sur la dernière `logic_version` : un rejeu ne demande aucune retouche.
- Les jeux de prédictions ont un cache de 30 s et le tableau de bord se rafraîchit toutes les 60 s.

![Superset : tableau de bord `predimaint`, vu avec le rôle Analyste (lecture seule), pendant une panne de démonstration](../captures/superset_dashboard_analyste.png)

**Pourquoi le seuil est à 0,955.** Le seuil n'est pas fixé à la main : c'est celui qui maximise le F1 sur la période de validation
(0,955 pour le GBT champion v4, 0,956 pour la v3 ; précision 0,80 et rappel 0,75 sur le test). Il paraît haut parce que les « probabilités » du modèle ne
sont pas calibrées. À l'entraînement, on garde 30 % des négatifs et on donne un poids de 9,4 aux positifs, pour compenser les 3 %
de pannes. Les deux effets multiplient la cote apparente d'une panne par environ 9,4 / 0,3 ≈ 31. En première approximation, un score
de 0,955 (cote 21) correspond donc à une probabilité réelle d'environ 40 %, et le score de 0,63 d'une machine « normalement » à
risque à environ 5 %. Ce qui compte est l'**ordre** des machines (AUC 0,93) et le seuil, choisis sur les mêmes scores. Une
calibration (isotone ou de Platt, sur la validation) rendrait les valeurs lisibles en pourcentage sans changer les alertes : c'est
une amélioration prévue.

**Panne de démonstration.** Le scoring est nocturne, et une heure en cours n'arrive dans Gold qu'après la fermeture de sa fenêtre
et le watermark : une alerte n'est pas visible en direct. Pour la soutenance, `make demo-panne M=M-042` force sur une machine une
dégradation progressive (signature d'un roulement, accélérée en 10 minutes au lieu de 24 à 72 h), puis un scoring de démonstration
toutes les 30 s : l'heure en cours est estimée sur les 3 dernières minutes de relevés Silver, avec les mêmes features, le même
modèle champion et le même seuil, puis fusionnée dans `gold/predictions` (le scoring nocturne la réécrit ensuite). Mesure : alerte
écrite dans Gold **5 à 8 min** après la commande selon la machine (plateforme gelée sur le champion v4 : M-010 en 5,3 à
5,5 min, M-061 en 6,1 à 6,5 min), donc visible dans Superset avant la panne (10 min).
C'est un mode de démonstration, documenté comme tel : la sensibilité varie selon les machines et le type de panne. La veille
de la soutenance, `make freeze-demo` met le DAG nocturne en pause et fige la version du modèle utilisée (alias MLflow `demo`) :
le délai mesuré ce jour-là reste valable le jour J.

## 7.2 Grafana et Prometheus (technique)

| Ligne du tableau de bord | Métriques |
|---|---|
| Kafka | débit par topic (`kafka-exporter`, ≈ 18 msg/s en live), messages par partition |
| Spark streaming | **lag** de chaque requête, débit, durée des lots, executors actifs |
| Capteurs | valeurs des 4 capteurs par machine (variable de sélection), état des machines, pannes |

Spark ne valide pas ses offsets dans un groupe de consommateurs Kafka : la métrique classique de lag est donc aveugle. Un
`StreamingQueryListener` publie à la place le `maxOffsetsBehindLatest` mesuré par Spark.

Une requête sans nouvelle donnée ne lance aucun micro-batch. Le listener compte donc aussi les événements « idle » de Spark
(toutes les 10 s) comme preuve de vie : seule une requête réellement bloquée passe au rouge (10 min sans activité).
Grafana est entièrement provisionné (source et tableau de bord en fichiers). Prometheus garde 2 jours d'historique.

![Grafana : supervision temps réel, haut du tableau de bord (débit Kafka, lag et lots du streaming, état des capteurs) ; capture complète avec les courbes des capteurs dans `docs/captures/grafana_supervision_temps_reel.png`](../captures/grafana_supervision_apercu.png){height=80mm}

\newpage

# 8. Gouvernance, sécurité et RGPD

## 8.1 Données personnelles et registre

Seuls les **techniciens** sont des personnes concernées : matricule, nom, prénom et email professionnel. Le registre des
traitements (`governance/registre_rgpd.md`) décrit quatre traitements :

1. la GMAO ;
2. l'archive brute ;
3. l'analyse et la prédiction ;
4. la supervision.

Pour chacun, il précise la finalité, la base légale, les données, la durée de conservation et les destinataires.

**Minimisation** :

- le modèle n'utilise aucune donnée de technicien ;
- les prédictions portent sur des machines, pas sur des personnes ;
- il n'y a pas de décision automatisée sur un individu.

## 8.2 Pseudonymisation dès Silver

- `matricule` → `matricule_hash = HMAC-SHA256(PII_SALT, matricule)`.
- Nom, prénom et email sont **supprimés**.

Un SHA-256 sans secret serait cassé par force brute : il n'y a que 90 000 matricules possibles. Le sel vit uniquement dans `.env`,
et le démarrage échoue s'il est absent ou trop faible. Le contrôle `make verif-silver` recherche les 72 valeurs personnelles de
Bronze dans Silver : aucune n'y est trouvée.

## 8.3 Droit à l'oubli de bout en bout

Une architecture Kappa garde tout, par principe : journal Kafka, archive Bronze, historique des versions Delta (*time travel*).
`make droit-oubli T=<id>` traite chacun de ces endroits :

| Endroit | Mécanisme |
|---|---|
| Base source | inscription dans un **registre d'effacement** (identifiant et date, sans donnée personnelle), puis `DELETE` ; les interventions passent à « technicien inconnu » |
| Kafka | Debezium publie la suppression et un **tombstone** ; la **compaction** efface les anciens enregistrements de la clé |
| Silver, Gold | le streaming applique la suppression (MERGE) et recalcule le cube |
| Bronze, anciennes versions | `DELETE` explicite (streaming arrêté : fenêtre de maintenance) |
| Time travel | `VACUUM RETAIN 0 HOURS`, la protection de rétention de Delta étant levée pour cette seule session |

Sans le registre, le chargeur idempotent de la base aurait **recréé** le technicien au prochain démarrage.

**Démonstration** (technicien 7) :

- 114 interventions détachées ;
- 4 lignes Bronze supprimées ;
- propagation à Silver et Gold en 2 min 30 ;
- l'email, le matricule **et son hash** ne sont plus trouvés nulle part ;
- `versionAsOf 0` échoue (fichiers détruits) ;
- seuls des tombstones restent dans Kafka après compaction.

Un contrôle positif sur un autre technicien retrouve bien ses données dans les trois couches : le test sait détecter une fuite.

## 8.4 Contrôle d'accès

| Composant | Mesure | Vérification |
|---|---|---|
| MinIO | `spark_rw` (tous les buckets, **seul sur `bronze`**), `bi_ro` (lecture seule de `gold`), `mlflow_rw` (`mlflow`) | `make verif-acces` : 18/18 (lecture et écriture réelles) |
| PostgreSQL | une base et un utilisateur par service ; `debezium` en réplication seule | `make check` |
| Superset | rôles `Admin` et `Analyste` : lecture seule, sans SQL Lab, 4 jeux de données Gold | `make verif-roles` : 6/6 |
| Secrets | uniquement dans `.env` (non versionné) ; générés aléatoirement ; contrôle avant chaque commit | aucune fuite |
| Réseau | tous les ports liés à `127.0.0.1` | — |

## 8.5 Catalogue OpenMetadata

OpenMetadata 1.6 tourne dans un profil séparé, **jamais en même temps que le profil `full`**, pour des raisons de mémoire. Ses
métadonnées sont stockées dans notre PostgreSQL. Il comprend :

- **Connecteur Delta Lake natif** : il lit le `_delta_log` sur MinIO, ce qui donne 23 tables sur 4 buckets, avec leurs colonnes
  et partitions. Le connecteur lisait toute la table pour en déduire le schéma ; nous l'avons limité au **schéma seul**, ce qui
  ramène l'ingestion de 6,5 millions de lignes à 266 Mo de pic. Le plan B (Unity Catalog) n'a pas été nécessaire.
- **Connecteur PostgreSQL** sur la base source. Les colonnes personnelles sont taguées `PII.Sensitive`, et le hash
  `PII.NonSensitive`.
- **Glossaire** (MTBF, MTTR, Disponibilité, Taux de pannes, Panne à 24 h, Pseudonymisation), relié aux colonnes des KPI.
- **Descriptions et équipes propriétaires**, alignées sur la répartition du trinôme.
- **Lignage** source → Bronze → Silver → Gold → ML (15 arêtes), créé par l'API REST, avec un lignage de colonne qui montre la
  pseudonymisation.

![OpenMetadata : table Silver `techniciens`, le hash du matricule tagué `PII.NonSensitive` et relié au terme « Pseudonymisation »](../captures/openmetadata_silver_techniciens_tags.png)

![OpenMetadata : lignage des techniciens (PostgreSQL → Bronze → Silver → Gold)](../captures/openmetadata_lignage_techniciens_zoom.png)

![OpenMetadata : lignage des capteurs (Bronze historique et live → Silver → Gold → features → prédictions)](../captures/openmetadata_lignage_capteurs_zoom.png)

\newpage

# 9. Ressources et exploitation locale

Toute la plateforme tourne sur un PC de 16 Go, sous WSL2 limité à 12 Go. Chaque service a une limite mémoire (`mem_limit`).

| Profil | Limites | Mesuré au repos | Pire cas mesuré |
|---|---|---|---|
| `full` (15 conteneurs) | 10,98 Go | 5,85 Go | ≈ 8,2 Go (entraînement nocturne) |
| `governance` (+ postgres, minio) | 4,65 Go | ≈ 2,6 Go | — |

Plusieurs réglages ont été dictés par des incidents mesurés, et non par des valeurs par défaut :

- **Worker Spark à 3 Go** : 2 executors de 1 Go de tas en occupent en réalité 1,5 Go chacun (métaspace, mémoire directe, arènes
  malloc). D'où des plafonds hors tas, `MALLOC_ARENA_MAX=2`, et des executors batch à 768 Mo.
- **Driver streaming à 1,5 Go**, avec une métaspace de 384 Mo : un `OutOfMemoryError: Metaspace` bloquait le driver alors que son
  healthcheck restait vert. Le healthcheck vérifie maintenant les executors, et un chien de garde redémarre l'application.
- **Airflow à 2,1 Go** : le driver d'entraînement y tourne (≈ 1,2 Go). Le budget total a été tenu en réduisant d'autres services
  sur la base de mesures.

Les versions de toutes les images sont figées dans un fichier unique (`docker/versions.env`). `make demo` remet la plateforme en
état de démonstration de façon idempotente : 40 secondes quand les données existent, environ 45 minutes sur une machine neuve.

\newpage

# 10. Limites et perspectives

| Limite | Perspective |
|---|---|
| Données synthétiques : scores optimistes | données réelles d'une usine, étiquetage des pannes par les techniciens, cas difficiles (capteurs qui dérivent, pannes sans signe) |
| Un broker Kafka, un worker Spark | cluster Kafka de 3 brokers, Spark sur Kubernetes |
| Rétention infinie des topics capteurs | *tiered storage* Kafka vers S3 |
| Cube réécrit entièrement | MERGE incrémental par mois au-delà de quelques millions d'interventions |
| Relevé live > 10 min de retard : perdu pour Gold (gardé en Silver) | rejeu, ou watermark plus long au prix de la latence |
| Pseudonymisation, pas anonymisation | gestion du sel dans un coffre-fort (Vault), rotation |
| `VACUUM RETAIN 0` pendant une fenêtre de maintenance | rétention Delta courte (7 jours) et effacements regroupés |
| Topics Kafka non catalogués dans OpenMetadata | connecteur Kafka, lignage automatique par OpenLineage |
| Rendu des interfaces non testé automatiquement | tests de bout en bout dans un navigateur (Playwright) |

\newpage

# 11. Organisation et méthodologie

## 11.1 Répartition des rôles

| Volet | Responsable prévu |
|---|---|
| Ingestion, lakehouse et qualité | Rim ZAKI |
| Analytics et ML | Chouaib IKTACHE |
| Orchestration, visualisation et gouvernance | Haitam SALAH-EDDINE |

Le détail de qui a fait quoi, tâche par tâche, est dans la fiche de contribution (`docs/fiche_contribution.md`). Une partie
importante des tâches prévues pour Rim et Chouaib a été réalisée par Haitam, avec un assistant de code. La fiche l'indique
honnêtement. La plateforme complète demande environ 11 Go de mémoire pour Docker et 16 Go de RAM sur le poste : seul le poste de
Haitam le permettait (8 Go pour Rim ; celui de Chouaib ne suffisait pas non plus). Le code a donc été exécuté, testé et intégré sur
ce poste.

## 11.2 Méthode de travail

- **Phases** : 12 phases (0 à 11), chacune sur une branche `phase-N-<sujet>`, fusionnée par une pull request. Une relecture était
  prévue pour chacune ; aucune relecture formelle n'a été enregistrée sur GitHub.
- **Contrat de contexte** : un fichier `CONTEXTE_PROJET.md` versionné rassemble le sujet, les décisions, les règles et le journal de chaque
  phase (problèmes, décisions, vérifications).
- **Tests à chaque phase** : `verif-bronze`, `verif-silver`, `verif-gold`, `verif-ml`, `verif-acces`, `verif-roles`,
  `verif-governance`. Ce sont des contrôles chiffrés et reproductibles, plutôt que des captures d'écran.
- **Notes au fil de l'eau** (`docs/notes_rapport.md`) et un **guide par phase** (`docs/guides/phase-N.md`) pour que chaque membre
  puisse expliquer chaque partie à l'oral.

## 11.3 Utilisation d'un assistant de code

Ce projet a été développé avec l'aide d'un assistant de code fondé sur un modèle de langage. Cet assistant a écrit une grande
partie du code, des scripts et de la documentation, à partir des décisions d'architecture, des règles et des contraintes que nous
avons fixées et consignées dans `CONTEXTE_PROJET.md`. Nous avons relu, exécuté et vérifié chaque livrable par des tests chiffrés. Les choix
d'architecture, les arbitrages et les limites présentés dans ce rapport sont les nôtres, et nous en répondons.

\newpage

# Annexe A — Commandes principales

| Commande | Effet |
|---|---|
| `make env` | crée `.env` avec des secrets aléatoires |
| `make demo` | met toute la plateforme en état de démonstration (idempotent) |
| `make generate-data` | génère l'historique et le rejoue dans Kafka |
| `make replay` | rejeu Kappa (version de logique + 1) |
| `make airflow-run` | exécute le DAG d'apprentissage |
| `make droit-oubli T=<id>` | effacement RGPD de bout en bout |
| `make governance` / `make demo-governance` | catalogue OpenMetadata |
| `make verif-bronze` … `make verif-governance` | contrôles chiffrés |

# Annexe B — Synthèse des vérifications

| Contrôle | Résultat |
|---|---|
| Bronze = Kafka | 6 457 773 = 6 457 773 ; 0 doublon ; 0 manquant |
| Silver + quarantaine = Kafka | 6 448 094 + 9 679 = 6 457 773 ; quarantaine 0,150 % |
| Rejets GE = anomalies injectées | 3 230 / 3 226 / 3 223 |
| Aucune donnée personnelle en Silver | 72 valeurs recherchées, 0 trouvée |
| Gold = Silver (agrégats horaires) | 6 448 094 relevés ; moyennes et écarts-types exacts |
| Cube cohérent | total = sites = faits (1 407 pannes) |
| Test anti-fuite des features | 0 différence |
| Modèle champion | GBT v4 : AUC 0,930, F1 0,775 (test) |
| Droit à l'oubli | 0 valeur personnelle restante ; time travel impossible ; compaction Kafka |
| Accès | MinIO 18/18 ; Superset 6/6 |
| Catalogue | 23 tables Delta + 5 PostgreSQL ; tags PII, glossaire, propriétaires, lignage |

<div class="paysage">

# Annexe C — Schéma d'architecture détaillé

![Schéma d'architecture détaillé (exporté de `docs/architecture.md`) : chaque topic, chaque requête streaming et chaque bucket](../captures/architecture.png)

</div>
