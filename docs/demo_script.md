# Script de démonstration (≈ 12 minutes)

> Pour : le trinôme, le jour de la soutenance. Objectif imposé : montrer la chaîne complète, **de l'ingestion au tableau de bord**.
> Chaque étape a son plan B : la démonstration ne doit jamais s'arrêter sur un écran d'erreur.

## Préparation (la veille et 45 minutes avant)

| Quand | Action | Vérifier |
|---|---|---|
| La veille | `make demo` complet, puis `make airflow-run` (≈ 25 min) | DAG en succès, champion dans MLflow |
| La veille | **`make freeze-demo`**, puis contrôler le délai de `make demo-panne M=M-010` (≈ 10 min) | `PLATEFORME GELÉE … version N` ; `ALERTE écrite … X min après la commande` (5 à 8 min attendues) |
| La veille | **Enregistrer une vidéo** de toute la démo (plan B ultime) ; rafraîchir les captures (`make captures`, `make captures-governance` : `docs/captures/`) | vidéo lisible hors ligne |
| La veille | journaux de preuve dans `preuves/` (déjà produits le 20/12 ; à refaire seulement si la plateforme a changé) : voir « Journaux de preuve » ci-dessous | chaque journal se termine par `RÉSULTAT : OK` / `exit 0` |
| H − 45 min | fermer les autres applications ; Docker Desktop démarré ; `make demo` | bilan affiché, `lag total` proche de 0, **`PLATEFORME GELÉE`** avec la même version que la veille |
| H − 10 min | ouvrir les onglets : Superset (connecté en `analyste` dans une fenêtre privée, `admin` dans l'autre), Grafana, Airflow, MLflow, Spark UI (4040), console MinIO | chaque page s'affiche |
| H − 5 min | un terminal à la racine du dépôt, police agrandie | `make help` |
| H − 5 min | **un second terminal** pour la panne de démonstration ; vérifier que M-010 n'a pas eu de panne dans l'heure d'horloge en cours (`docker compose logs --since 60m iot-simulator \| grep M-010`) | aucune ligne `PANNE M-010` |

Le dossier `preuves/` est local : il n'est pas versionné et n'est ajouté à aucun commit (une copie est jointe au dossier
`4_demonstration/` du livrable).

### Journaux de preuve (`preuves/`)

Ces étapes sont trop longues pour être lancées pendant la soutenance : on montre leur journal, produit la veille.

| Journal | Commande qui l'a produit | Durée | Ce qu'on y montre |
|---|---|---|---|
| `preuves/verifs.log` | `make verif-bronze verif-silver verif-gold verif-ml verif-acces verif-roles`, puis `make verif-governance` (profil `governance`) | ≈ 10 min | un `RÉSULTAT : OK` par contrôle |
| `preuves/droit_oubli.log` | `make verif-gold`, `make droit-oubli T=15` (technicien synthétique, 101 interventions), `make verif-gold` | ≈ 12 min | étapes 0 à 4, `RÉSULTAT : OK`, KPI avant / après, services healthy |
| `preuves/replay-rapport.log` | `make replay-rapport` | 3 à 7 min selon la charge | Silver v1 / v2 (+ 3 230 relevés), quarantaine 0,200 % → 0,150 %, KPI par version |

## Déroulé

| Temps | Qui | Étape | Commande ou écran | Ce qu'on dit | Plan B |
|---|---|---|---|---|---|
| 0:00 | Haitam | **Plateforme en marche** | terminal : `docker compose ps` (ou la fin de `make demo`) | « 15 services, chacun avec une limite mémoire, 11 Go au total. » | `make demo` (40 s) |
| 0:30 | Haitam | *(second terminal, sans s'arrêter)* lancer `make demo-panne M=M-010` | `[DÉMO] commande envoyée : M-010, dégradation « roulement » sur 600 s` | « Je lance une panne de démonstration : on y revient à 8:30. » | voir « Panne de démonstration » ci-dessous |
| 1:00 | Rim | **Ingestion en direct** | Grafana, ligne Kafka : débit `iot.sensors.raw` ≈ 18 msg/s ; `make kafka-offsets` deux fois | « Les capteurs arrivent dans Kafka, puis l'historique de 6,46 M relevés est rejoué dans le même journal. » | `make kafka-sample` (3 messages bruts) |
| 2:00 | Rim | **CDC Debezium** | terminal : `docker compose logs --tail 6 intervention-writer` (`[INSERT] … en_cours`, `[UPDATE] … terminee`), puis `make kafka-sample T=maintenance.public.interventions` (enveloppe Debezium `before`/`after`/`op`) | « Chaque panne du simulateur devient une intervention dans Postgres ; Debezium publie chaque INSERT et UPDATE. » | capture des événements `c`/`u` |
| 3:00 | Rim | **Médaillon et qualité** | Spark UI (4040) : 6 requêtes ; console MinIO : buckets ; `preuves/verifs.log` (verif-silver) | « Bronze = Kafka à l'offset près. GE dans `foreachBatch` : rejets = anomalies injectées, avec leur raison. » | `preuves/verifs.log` |
| 4:30 | Rim | **Rejeu Kappa** | `preuves/replay-rapport.log` (sortie de `make replay-rapport`, 3 à 7 min : produite la veille) | « On a changé une règle, incrémenté la version : Silver et Gold ont été reconstruits depuis l'offset 0, avec + 3 230 relevés. » | tableau de la diapositive 6 |
| 5:30 | Chouaib | **Cube et KPI** | Superset `admin` : KPI globaux, pannes par site et par mois | « ROLLUP et CUBE en Spark SQL ; MTTR 3 h, disponibilité 99,6 %. » | captures du tableau de bord |
| 6:30 | Chouaib | **ML et MLflow** | MLflow : expérience, comparaison des 3 runs, matrice de confusion, modèle `champion` | « Découpage temporel, seuil choisi en validation, GBT F1 0,78 contre 0,61 pour la règle. » | diapositive 8 |
| 7:30 | Haitam | **Airflow** | Airflow : graphe du DAG, dernière exécution verte, XCom de `evaluation` | « Chaque nuit : qualité, cube, features, entraînement, promotion contrôlée, scoring. » | `make airflow-status` |
| 8:30 | Chouaib | **Prédictions en direct** | second terminal : `ALERTE écrite dans gold/predictions … min après la commande` ; Superset : rafraîchir, compteur « Machines en alerte » et « Top 10 des machines par risque » (M-010 au-dessus de la ligne du seuil) ; Grafana : vibration de M-010 qui monte | « La vibration a monté depuis 5 minutes ; le même modèle champion, avec le même seuil, la fait passer au-dessus de 0,955 : l'alerte est dans Gold, et Superset la lit en lecture seule. » | voir ci-dessous |
| 9:30 | Haitam | **Sécurité** | fenêtre `analyste` : pas d'édition ni de SQL Lab ; `make verif-acces` (20 s) | « bi_ro ne voit pas bronze ; l'analyste ne peut rien modifier. » | `make verif-roles`, ou `preuves/verifs.log` |
| 10:30 | Haitam | **Droit à l'oubli** | `preuves/droit_oubli.log` (technicien 15 : étapes 0 à 4, résultat, KPI avant / après) ; `SELECT * FROM droits_oubli` | « Postgres, tombstone et compaction Kafka, Bronze, Silver, Gold, VACUUM du time travel : 0 donnée restante. » | — (déjà un journal) |
| 11:30 | Haitam | **Catalogue** | captures OpenMetadata : tags PII, lignage de `silver.techniciens`, glossaire | « OpenMetadata ne tourne jamais avec full (RAM) : on montre le résultat de `make demo-governance`. » | — |
| 12:00 | Haitam | Conclusion | diapositive 13 | limites et bilan | — |

## Panne de démonstration (`make demo-panne`)

**C'est un mode de démonstration**, pas un comportement normal du simulateur. En production, une dégradation dure de 24 à 72 h
et le scoring est nocturne ; ici, elle est accélérée en 10 minutes et un scoring de démonstration tourne toutes les 30 s.

1. `make demo-panne M=M-010` (valeurs par défaut : `TYPE=roulement DUREE=600`) :
   - le simulateur dégrade M-010 progressivement pendant 10 min (vibration et température qui montent, signature du roulement),
     puis déclare la panne (arrêt, intervention créée dans Postgres, visible dans le CDC) ;
   - en parallèle, `scoring_demo.py` estime l'heure en cours sur les 3 dernières minutes de relevés Silver, calcule les mêmes features
     que le scoring nocturne, applique le modèle `champion` et son seuil, et écrit dans `gold/predictions` toutes les 30 s ;
   - la commande s'arrête dès que la machine passe en alerte.
2. Délai d'alerte : **5 à 8 min** selon la machine. Mesures (roulement, 600 s) :

   | Essai | Alerte écrite dans Gold | Visible dans Superset | Panne |
   |---|---|---|---|
   | M-042, champion v3 (seuil 0,956) | + 4,8 min (0,971) | ≤ + 6,3 min | + 10 min |
   | M-042, champion v3, 2e essai | + 4,7 min (0,964) | ≤ + 6,2 min (capture prise à ≈ + 6 min) | + 10 min |
   | M-061, champion v4 (seuil 0,955) | + 6,5 min (0,961) | ≤ + 8 min (capture prise à ≈ + 7 min) | + 10 min |
   | **Plateforme gelée (v4)**, 3 machines en même temps : M-010 | **+ 5,5 min (0,972)** | ≤ + 7 min | + 10 min |
   | même essai : M-061 | + 6,5 min (0,964) | ≤ + 8 min | + 10 min |
   | même essai : M-042 (panne de démo 1 h plus tôt) | + 8,1 min (0,957, à peine au-dessus du seuil) | ≤ + 9,5 min | + 10 min |
   | **20/12, plateforme gelée (v4) : M-010 (retenue)** | **+ 5,3 min** | ≤ + 7 min | + 10 min |
   | 20/12 : M-061 | + 6,1 min | ≤ + 7,5 min | + 10 min |
   | 20/12 : M-042 | + 5,2 min | ≤ + 7 min | + 10 min |

   M-010 est retenue : à peine plus lente que M-042 le 20/12, mais régulière (5,5 puis 5,3 min), alors que M-042 a varié
   de 4,8 à 8,1 min selon son historique récent.

   Le premier cycle de scoring arrive à ≈ + 1 min (démarrage de Spark), puis un cycle toutes les 30 s ; la probabilité monte
   nettement 30 à 60 s avant l'alerte (M-042 à 0,85, M-061 à 0,88). Superset : cache des jeux de prédictions 30 s,
   rafraîchissement automatique 60 s (ou bouton « Rafraîchir »).
   Lancée à 0:30, l'alerte (5 à 8 min) est donc écrite entre 5:30 et 8:30, avant l'étape 8:30 ; la panne arrive vers 10:30
   (pendant l'étape Sécurité : l'intervention créée apparaît dans le CDC).
3. **Plan B** si le délai est trop long (machine lente, alerte pas encore là à 8:30) :
   - passer d'abord à l'étape 9:30 et revenir aux prédictions juste après (l'alerte arrive avant la panne, à + 10 min) ;
   - si la machine est tombée sans alerte : montrer le journal du second terminal (probabilité qui monte cycle après cycle) et la
     capture `docs/captures/superset_dashboard_analyste.png` (alerte de M-061 enregistrée le 18/12, à refaire la veille) ;
   - plan B ultime : la vidéo.
4. Précautions :
   - ne pas réutiliser une machine dans la même heure d'horloge après sa panne (l'heure de la panne est exclue du scoring) ;
     machines de secours : M-061 ou M-042 (même type de panne) ;
   - toutes les machines ne réagissent pas avec la même force (5 à 8 min selon la machine) ; la sensibilité dépend de
     l'historique de la machine et du modèle champion, qui change à chaque réentraînement nocturne : **geler la plateforme
     (`make freeze-demo`) et refaire la mesure la veille** ; gelée, elle garde le modèle mesuré (DAG en pause, alias MLflow `demo`) ;
   - `make demo-score` relance seulement le scoring de démonstration (12 min, toutes les 30 s), sans forcer de panne.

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
| `demo-panne` : pas d'alerte à 8:30 | machine lente, ou machine déjà tombée dans l'heure | plan B ci-dessus ; relancer sur M-061 ou M-042 |
| Docker Desktop arrêté | — | relancer Docker Desktop, puis `make demo` (≈ 3 min) ; pendant ce temps, passer la vidéo |
