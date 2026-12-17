# Guide Phase 6 : Superset, Prometheus et Grafana

> Pour : Rim (dashboard Superset), Chouaib (Grafana + Prometheus) et tout le trinôme.
> Réalisé par : Haitam avec un assistant de code (tâches prévues pour Rim et Chouaib).

## 1. L'idée en une phrase

Deux écrans pour deux publics :
- **Superset**, pour le **métier** (responsable maintenance) : « combien de pannes, où, quel coût, quelles machines risquent de
  tomber en panne demain ? », à partir de Gold ;
- **Grafana**, pour l'**équipe technique** : « est-ce que la plateforme tourne bien maintenant ? ». Débit Kafka, retard du
  streaming, valeurs des capteurs en direct.

## 2. Le schéma

```mermaid
flowchart LR
    subgraph Lakehouse
      G[(Gold Delta<br/>kpi_rollup, kpi_machine,<br/>cube_pannes, predictions)]
    end
    G -->|delta_scan, compte bi_ro<br/>lecture seule| D[DuckDB<br/>dans Superset]
    D --> S[Superset<br/>tableau de bord métier]

    K[Kafka] --> KE[kafka-exporter<br/>offsets des topics]
    ST[spark-streaming<br/>listener : lag, débit] --> P
    SIM[iot-simulator<br/>valeurs des capteurs] --> P
    KE --> P[(Prometheus<br/>2 jours)]
    P --> GR[Grafana<br/>supervision temps réel]
```

## 3. Superset : le tableau de bord métier

| Zone | Graphiques |
|---|---|
| En haut | 5 chiffres clés : pannes, MTTR, MTBF, disponibilité, machines en alerte |
| Milieu | tableau par site (pannes, MTTR, MTBF, disponibilité, coût) ; pannes par site et type de machine |
| Milieu | pannes par mois et par site ; répartition par type de panne |
| En bas | **machines à risque** (dernière probabilité de panne < 24 h) ; machines les plus en panne |

**Exemple concret.** Le tableau « Machines à risque » trie les machines par probabilité. Si M-078 est à 0,54 et que le seuil du
modèle est 0,956, elle n'est pas en alerte. Elle mérite tout de même d'être surveillée : c'est la plus proche du seuil.

**Comment Superset lit Gold sans serveur Spark ?**
- Superset embarque **DuckDB**, un moteur SQL qui tient dans une bibliothèque Python.
- Son extension `delta` lit les tables Delta directement sur MinIO :

  ```sql
  SELECT site, sum(nb_pannes) FROM delta_scan('s3://gold/kpi_rollup') WHERE niveau = 'site' GROUP BY site
  ```

- Il se connecte avec le compte **`bi_ro`** : lecture seule, bucket `gold` uniquement. Superset ne peut donc ni modifier les
  données, ni voir Bronze (données personnelles en clair) ou Silver.

**Versionné et automatique.**
- `superset/dashboard_predimaint.zip` est importé à chaque démarrage de Superset.
- Les jeux de données suivent la dernière `logic_version` : après un rejeu, rien à refaire.

## 4. Grafana : la supervision temps réel

| Ligne | Panneaux | Question à laquelle on répond |
|---|---|---|
| Kafka | débit par topic (messages/s), nombre de messages | Les données arrivent-elles ? |
| Spark streaming | **retard Kafka par requête**, débit traité, durée des lots, secondes depuis le dernier lot, executors | Le streaming suit-il le rythme ? |
| Capteurs | machines en dégradation ou à l'arrêt, température par site, vibration max, 4 courbes pour la machine choisie | Que se passe-t-il dans l'usine, maintenant ? |

**Le « lag des consommateurs », expliqué simplement.**
- Le lag, c'est le nombre de messages arrivés dans Kafka mais pas encore traités.
- Spark garde sa position dans ses checkpoints, et non dans Kafka : l'outil classique (`kafka_consumergroup_lag`) ne le voit pas.
- On demande donc à Spark lui-même : à la fin de chaque micro-batch, il mesure de combien de messages il est en retard
  (`maxOffsetsBehindLatest`), et un listener publie ce chiffre pour Prometheus.
- Exemple : si le simulateur envoie 18 messages/s et que le lag reste proche de 0, le streaming suit. S'il monte sans arrêt, le
  streaming est trop lent, et il faut plus de cœurs ou des lots plus gros.

## 5. Lancer

```bash
make up-full          # tout le profil full, dont Superset, Prometheus, Grafana et kafka-exporter
make simulator        # flux IoT temps réel (pour voir bouger Grafana)
make metriques        # les 4 cibles Prometheus doivent être « up »
```

| Outil | URL | Compte |
|---|---|---|
| Superset | http://localhost:8088/superset/dashboard/predimaint/ | `admin` / `SUPERSET_ADMIN_PASSWORD` |
| Grafana | http://localhost:3000 (tableau de bord d'accueil) | `admin` / `GRAFANA_ADMIN_PASSWORD` |
| Prometheus | http://localhost:9090 | — |

## 6. Démontrer (5 minutes)

1. **Superset** : les 5 chiffres clés, puis le tableau « Machines à risque ».
2. **Grafana**, ligne « Capteurs » : choisir une machine en dégradation (panneau « Machines en dégradation », log du simulateur
   `[DÉGRADATION] M-0xx`) et montrer sa vibration qui monte.
3. Quelques minutes plus tard, la panne : le panneau « Machines à l'arrêt » passe à 1. Dans Postgres, l'intervention apparaît, le
   CDC Debezium la transmet, et le cube Gold est mis à jour : Superset affiche une panne de plus après actualisation
   (cache de 5 minutes).
4. **Grafana**, ligne « Spark streaming » : arrêter le worker Spark (`docker compose stop spark-worker`). « Secondes depuis le dernier
   micro-batch » passe au rouge et le lag monte. On relance le worker : si l'arrêt a duré plus de 3 minutes, le chien de garde
   relance aussi l'application streaming, qui repart de ses checkpoints. Le lag redescend ensuite.

## 7. Questions probables du jury

**1. Pourquoi deux outils de visualisation ?**
Ils n'ont pas le même public ni la même échelle de temps. Superset sert à l'analyse métier, sur des données consolidées en Gold
(jours, mois, sites). Grafana sert à la supervision technique, sur des métriques à 15 secondes, gardées 2 jours. Les mélanger
donnerait un outil mal adapté aux deux.

**2. Pourquoi DuckDB et pas Spark pour Superset ?**
Un serveur Spark SQL permanent demanderait environ 1 Go de RAM et 2 cœurs, que nous n'avons pas : budget de 11 Go, et 2 cœurs
déjà pris par le streaming. Les tables Gold sont petites (KPI, cube, prédictions). DuckDB les lit en quelques millisecondes, sans
service supplémentaire. Si Gold grossissait, on passerait à Trino ou au Spark Thrift Server.

**3. Comment garantissez-vous que Superset ne voit pas les données personnelles ?**
Par trois barrières :
- le compte MinIO `bi_ro` n'a accès qu'en lecture, et seulement au bucket `gold` (refus testé sur bronze) ;
- Gold ne contient pas d'email ni de nom, et les techniciens y sont pseudonymisés ;
- les identifiants `bi_ro` ne sont pas stockés dans Superset : ils viennent de `.env`.

**4. Que se passe-t-il pour Superset après un rejeu Kappa (`LOGIC_VERSION` 3) ?**
Les jeux de données filtrent sur `logic_version = max(logic_version)`. Dès que la v3 est écrite dans Gold, le tableau de bord
l'affiche, sans modification. Pendant le rejeu, il continue d'afficher la v2, qui est complète.

**5. Le tableau de bord serait-il recréé sur une autre machine ?**
Oui. L'export (`superset/dashboard_predimaint.zip`) est versionné et importé au démarrage. Nous l'avons testé en vidant la base de
métadonnées de Superset : tout est revenu au redémarrage. Grafana est aussi entièrement provisionné à partir de fichiers.
