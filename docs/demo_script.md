# Script de démonstration (≈ 12 minutes)

> Pour : le trinôme, le jour de la soutenance. Objectif imposé : montrer la chaîne complète, **de l'ingestion au tableau de bord**.
> Chaque étape a son plan B : la démonstration ne doit jamais s'arrêter sur un écran d'erreur.

## Préparation (la veille et 45 minutes avant)

| Quand | Action | Vérifier |
|---|---|---|
| La veille | `make demo` complet, puis `make airflow-run` (≈ 25 min) | DAG en succès, champion dans MLflow |
| La veille | **Enregistrer une vidéo** de toute la démo (plan B ultime) ; rafraîchir les captures (`make captures`, `make captures-governance` : `docs/captures/`) | vidéo lisible hors ligne |
| La veille | `make droit-oubli T=12 > preuves/droit_oubli.log` (≈ 8 min, trop long en direct) | `RÉSULTAT : OK` et `exit 0` à la fin |
| La veille | `make verif-bronze verif-silver verif-gold verif-ml > preuves/verifs.log` | 4 × `RÉSULTAT : OK` |
| H − 45 min | fermer les autres applications ; Docker Desktop démarré ; `make demo` | bilan affiché, `lag total` proche de 0 |
| H − 10 min | ouvrir les onglets : Superset (connecté en `analyste` dans une fenêtre privée, `admin` dans l'autre), Grafana, Airflow, MLflow, Spark UI (4040), console MinIO | chaque page s'affiche |
| H − 5 min | un terminal à la racine du dépôt, police agrandie | `make help` |

Le dossier `preuves/` est local : il n'est pas versionné et n'est ajouté à aucun commit.

## Déroulé

| Temps | Qui | Étape | Commande ou écran | Ce qu'on dit | Plan B |
|---|---|---|---|---|---|
| 0:00 | Haitam | **Plateforme en marche** | terminal : `docker compose ps` (ou la fin de `make demo`) | « 15 services, chacun avec une limite mémoire, 11 Go au total. » | `make demo` (40 s) |
| 1:00 | Rim | **Ingestion en direct** | Grafana, ligne Kafka : débit `iot.sensors.raw` ≈ 18 msg/s ; `make kafka-offsets` deux fois | « Les capteurs arrivent dans Kafka, puis l'historique de 6,46 M relevés est rejoué dans le même journal. » | `make kafka-sample` (3 messages bruts) |
| 2:00 | Rim | **CDC Debezium** | terminal : `docker compose logs --tail 6 intervention-writer` (`[INSERT] … en_cours`, `[UPDATE] … terminee`), puis `make kafka-sample T=maintenance.public.interventions` (enveloppe Debezium `before`/`after`/`op`) | « Chaque panne du simulateur devient une intervention dans Postgres ; Debezium publie chaque INSERT et UPDATE. » | capture des événements `c`/`u` |
| 3:00 | Rim | **Médaillon et qualité** | Spark UI (4040) : 6 requêtes ; console MinIO : buckets ; `preuves/verifs.log` (verif-silver) | « Bronze = Kafka à l'offset près. GE dans `foreachBatch` : rejets = anomalies injectées, avec leur raison. » | `preuves/verifs.log` |
| 4:30 | Rim | **Rejeu Kappa** | `make replay-rapport` (comparaison v1 / v2) | « On a changé une règle, incrémenté la version : Silver et Gold ont été reconstruits depuis l'offset 0, avec + 3 230 relevés. » | tableau de la diapositive 6 |
| 5:30 | Chouaib | **Cube et KPI** | Superset `admin` : KPI globaux, pannes par site et par mois | « ROLLUP et CUBE en Spark SQL ; MTTR 3 h, disponibilité 99,6 %. » | captures du tableau de bord |
| 6:30 | Chouaib | **ML et MLflow** | MLflow : expérience, comparaison des 3 runs, matrice de confusion, modèle `champion` | « Découpage temporel, seuil choisi en validation, GBT F1 0,78 contre 0,61 pour la règle. » | diapositive 8 |
| 7:30 | Haitam | **Airflow** | Airflow : graphe du DAG, dernière exécution verte, XCom de `evaluation` | « Chaque nuit : qualité, cube, features, entraînement, promotion contrôlée, scoring. » | `make airflow-status` |
| 8:30 | Chouaib | **Prédictions au tableau de bord** | Superset : graphique « machines à risque » ; Grafana : capteurs de la machine la plus à risque | « Le scoring écrit dans Gold ; Superset le lit avec un compte en lecture seule. » | captures |
| 9:30 | Haitam | **Sécurité** | fenêtre `analyste` : pas d'édition ni de SQL Lab ; `make verif-acces` (20 s) | « bi_ro ne voit pas bronze ; l'analyste ne peut rien modifier. » | `make verif-roles` |
| 10:30 | Haitam | **Droit à l'oubli** | `preuves/droit_oubli.log` (étapes 0 à 4 et résultat) ; `SELECT * FROM droits_oubli` | « Postgres, tombstone et compaction Kafka, Bronze, Silver, Gold, VACUUM du time travel : 0 donnée restante. » | — (déjà un journal) |
| 11:30 | Haitam | **Catalogue** | captures OpenMetadata : tags PII, lignage de `silver.techniciens`, glossaire | « OpenMetadata ne tourne jamais avec full (RAM) : on montre le résultat de `make demo-governance`. » | — |
| 12:00 | Haitam | Conclusion | diapositive 13 | limites et bilan | — |

## Option : OpenMetadata en direct (si le jury le demande, ≈ 4 min)

1. `make governance` : arrête `full` et démarre OpenMetadata (≈ 2 min). Prévenir que le reste de la plateforme s'arrête.
2. `make demo-governance` (≈ 1 min), puis http://localhost:8585 :
   - table `techniciens` et ses tags PII ;
   - lignage de `silver.techniciens` ;
   - glossaire.
3. Ensuite, `make up-full` pour revenir à la plateforme complète (≈ 3 min).

## Incidents connus et réponses

| Symptôme | Cause probable | Réaction (≤ 1 min) |
|---|---|---|
| Superset : graphiques vides | streaming en rattrapage, ou Gold en cours de réécriture | rafraîchir après 20 s ; sinon passer aux captures |
| Spark UI : 0 executor | `spark-master` recréé par Compose | le chien de garde relance le streaming en 3 min ; continuer avec Grafana |
| Grafana : lag qui monte | rattrapage après un redémarrage | c'est normal : « le lag redescend, c'est le streaming qui rattrape » |
| Machine lente | autre application gourmande | fermer le navigateur inutile ; `docker stats --no-stream` |
| Docker Desktop arrêté | — | relancer Docker Desktop, puis `make demo` (≈ 3 min) ; pendant ce temps, passer la vidéo |
