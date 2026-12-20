# Préparation de l'oral : 31 questions probables du jury

Chaque question a une réponse courte, à dire avec ses propres mots, et le membre **le mieux placé** pour répondre selon la
répartition prévue des rôles :

- **Rim** : ingestion, lakehouse et qualité ;
- **Chouaib** : analytics et ML ;
- **Haitam** : orchestration, visualisation et gouvernance, ainsi que l'architecture d'ensemble.

Les chiffres viennent du rapport et des contrôles `make verif-*`. Celui qui répond peut toujours passer la parole : « Chouaib
peut préciser le protocole ».

Conseil : si une question porte sur une partie que vous n'avez pas codée vous-même, dites-le simplement et répondez à partir de
ce que vous avez relu et testé. Le jury apprécie plus l'honnêteté qu'une réponse inventée.

---

## A. Architecture et choix de Kappa

**1. Pourquoi Kappa plutôt que Lambda ?** — *Haitam*
Toutes nos sources sont des événements : relevés de capteurs horodatés, changements de la base capturés en CDC. Même
l'historique est rejoué dans Kafka. Avec Kappa, il n'y a qu'un seul code de traitement (Spark Structured Streaming). Lambda
nous aurait obligés à écrire la même logique deux fois, en batch et en streaming, avec le risque que les deux versions divergent.

**2. Comment démontrez-vous le rejeu ?** — *Rim*
On change une règle de qualité, on incrémente `LOGIC_VERSION` et on lance `make replay`. Le job repart d'un checkpoint vide,
donc il relit Kafka depuis l'offset 0 et reconstruit Silver et Gold. Résultat mesuré : de 6 444 864 à 6 448 094 relevés en
Silver (+ 3 230, exactement les relevés réintégrés), et un taux de quarantaine qui passe de 0,200 % à 0,150 %.

**3. Quelles sont les limites de Kappa dans votre projet ?** — *Haitam*
La rétention infinie des topics capteurs fait grossir le disque sans fin. Le rejeu complet prend environ 15 minutes et
s'allonge avec l'historique. Enfin, un topic compacté ne garde que le dernier état par clé, donc on ne peut pas rejouer
l'historique complet des modifications de la base.

**4. Pourquoi une seule application streaming pour Bronze, Silver et Gold ?** — *Rim*
Pour tenir dans la mémoire d'un PC : un seul driver de 1,5 Go plutôt que trois. L'application est plafonnée à 2 cœurs sur 4,
ce qui laisse toujours 2 cœurs aux jobs lancés par Airflow.

**5. Pourquoi Silver et Gold relisent-ils Kafka et pas Bronze ?** — *Rim*
C'est le principe de Kappa : le journal Kafka est la source de vérité, donc le rejeu doit partir de Kafka. Bronze est une archive
brute en version fixe, jamais rejouée.

**6. Comment l'ensemble tient-il dans un PC portable ?** — *Haitam*
Chaque service a une limite mémoire (`mem_limit`). Le profil complet est à 10,98 Go de limites, pour environ 5,9 Go mesurés au
repos et 8,2 Go au pire pendant l'entraînement. OpenMetadata tourne dans un profil séparé, jamais en même temps que le reste.

## B. Kafka et CDC

**7. Comment fonctionne le CDC avec Debezium ?** — *Rim*
PostgreSQL est configuré en `wal_level=logical`. Debezium lit le journal des transactions (WAL) par un slot de réplication et
publie chaque INSERT, UPDATE ou DELETE dans un topic `maintenance.public.<table>`. Pendant la démo, chaque panne simulée crée
une intervention en base, et on voit l'événement arriver en direct.

**8. Pourquoi les topics CDC sont-ils compactés, et les topics capteurs en rétention infinie ?** — *Rim*
Pour reconstruire une dimension (machines, techniciens…), seul le dernier état par clé compte : la compaction suffit. Les
capteurs, eux, sont le journal du rejeu ; on ne doit rien perdre. Ils ne contiennent aucune donnée personnelle, seulement
`machine_id`.

**9. Comment garantissez-vous l'absence de doublons dans Bronze ?** — *Rim*
Spark Structured Streaming avec checkpoint et écriture Delta transactionnelle donne une écriture exactly-once. Nous l'avons
vérifié : Bronze contient exactement les 6 457 773 messages de Kafka, avec 0 doublon et 0 manquant.

**10. Comment l'historique est-il injecté sans être pris pour des données en retard ?** — *Rim*
L'historique passe par son propre topic, `iot.sensors.history`, rejoué avant le flux temps réel. Le seul watermark du pipeline
est dans Gold, sur le flux live ; l'historique est agrégé par une requête séparée, sans watermark.

## C. Médaillon et qualité

**11. Quelle est la différence entre Bronze, Silver et Gold chez vous ?** — *Rim*
Bronze est la copie brute de Kafka, avec `ingestion_ts` et `source`. Silver est nettoyé, typé, dédupliqué et pseudonymisé.
Gold contient les tables métier : le cube et les KPI, les agrégats horaires, les features ML et les prédictions.

**12. Où et comment Great Expectations est-il appliqué ?** — *Rim*
À l'entrée de Silver, dans le `foreachBatch` de chaque micro-lot. Les lignes valides vont en Silver, les invalides en
quarantaine (`s3a://quarantine/...`), avec la raison du rejet. Les rejets correspondent exactement aux anomalies injectées
par le générateur.

**13. Comment dédupliquez-vous sans état streaming ?** — *Rim*
Les doublons dans un même lot partent en quarantaine. Entre les lots, on fait une anti-jointure avec Silver, limitée aux
partitions du mois concerné. Il n'y a ni état ni watermark à gérer.

**14. Pourquoi le watermark est-il seulement dans Gold ?** — *Rim*
Un watermark écarte les données en retard. En Bronze ou en Silver, ce serait une perte de données. On le met seulement là où une
fenêtre temporelle l'exige : les agrégats horaires du flux live, avec 10 minutes de retard toléré.

## D. Machine Learning et métriques

**15. Comment avez-vous construit les features ?** — *Chouaib*
Une ligne = une machine pendant une heure. Pour chaque capteur : moyennes mobiles, écarts-types, lags, tendance et z-score
sur 7 jours. Toutes les fenêtres regardent seulement le passé (`rowsBetween(-(n-1), 0)`). Le label vaut 1 si une panne
corrective survient dans les 24 heures qui suivent.

**16. Comment évitez-vous la fuite de données ?** — *Chouaib*
D'abord, les fenêtres ne regardent que le passé. Ensuite, le découpage entraînement / validation / test est temporel, avec un jour
d'embargo entre les périodes. Enfin, un test anti-fuite recalcule les features sur des données coupées à une date donnée : il
trouve 0 différence.

**17. Pourquoi ne pas regarder l'accuracy ?** — *Chouaib*
Seulement 3 % des lignes sont positives. Un modèle qui répond toujours « pas de panne » aurait 97 % d'accuracy et ne servirait
à rien. On suit l'AUC, le F1, la précision, le rappel et la matrice de confusion.

**18. Quels modèles avez-vous comparés, et lequel gagne ?** — *Chouaib*
Une règle de référence (un seul z-score), une régression logistique et des Gradient-Boosted Trees. Sur le test, le GBT obtient
F1 0,777 et AUC 0,929, contre 0,607 et 0,838 pour la référence. Le champion actuel (version 4, réentraînée par le DAG du 18/12) obtient F1 0,775 et AUC 0,930.

**19. Pourquoi le seuil d'alerte est-il à 0,955 ? N'est-ce pas trop haut ?** — *Chouaib*
Le seuil est celui qui maximise le F1 sur la période de validation (jamais sur le test). Il est stocké en tag de la version
du modèle, et le scoring l'utilise tel quel. Il paraît haut parce que le score du modèle n'est pas une probabilité calibrée.
Pour apprendre malgré 3 % de positifs, on a gardé 30 % des négatifs et donné un poids de 9,4 aux positifs. Le modèle voit donc
un monde où les pannes sont environ 31 fois plus fréquentes, et ses scores sont poussés vers 1. Un score de 0,955 correspond à une
cote de 21 contre 1, soit environ 0,7 contre 1 une fois divisée par 31 : une probabilité réelle d'environ 40 %. Seul le classement
des machines compte. Pour afficher de vraies probabilités, il faudrait calibrer le modèle (régression isotonique ou de Platt sur la
validation) ; c'est une piste d'amélioration.

**20. Vos scores ne sont-ils pas trop beaux pour être vrais ?** — *Chouaib*
Les données sont synthétiques : le modèle retrouve des signatures que nous avons nous-mêmes programmées. Nous mesurons donc la
qualité de la chaîne (absence de fuite, protocole, registre), pas une capacité à prédire de vraies pannes. Les pannes quasi
soudaines (15 %) restent imprévisibles et expliquent la plupart des faux négatifs.

**21. Que montre le cube ?** — *Chouaib*
Un schéma en étoile avec quatre dimensions et la table de faits des interventions. `ROLLUP` donne la hiérarchie site → ligne →
machine, et `CUBE` les croisements site × type de machine × type de panne × mois. Les KPI sont recalculés à partir des sommes,
jamais en moyennant des moyennes.

## E. Airflow et MLflow

**22. Que fait le DAG Airflow ?** — *Haitam*
Chaque nuit à 03:00 : contrôles qualité, cube, features, entraînement, évaluation, enregistrement, puis scoring. Une seule
tâche tourne à la fois, chacune avec deux reprises. Le streaming n'est pas dans Airflow : c'est un service permanent, surveillé
par son healthcheck.

**23. Comment Airflow lance-t-il Spark ?** — *Haitam*
Par `spark-submit` depuis l'image Airflow, qui contient Java 17, pyspark 3.5.10 et les mêmes jars que l'image Spark. Nous avons
écarté l'autre option, qui consistait à monter le socket Docker : elle donne un accès root à la machine hôte.

**24. Quand un nouveau modèle devient-il champion ?** — *Haitam*
Seulement si son AUC de test est ≥ 0,80, si son F1 de test bat la référence, et si son F1 de validation est au moins égal à
celui du champion actuel (à 0,01 près). Sinon il est enregistré avec le tag `non_promu`, et la production ne change pas. Le
scoring charge toujours `models:/predimaint_panne_24h@champion`.

**25. Qu'est-ce qui est tracé dans MLflow ?** — *Haitam*
Les paramètres, les métriques (AUC, F1, précision, rappel), la matrice de confusion, les importances des variables et le modèle
lui-même. Les métadonnées sont dans PostgreSQL et les artefacts dans MinIO.

## F. Gouvernance et RGPD

**26. Quelles données personnelles avez-vous, et comment les protégez-vous ?** — *Haitam*
Les techniciens : nom, prénom, email, matricule. Dès Silver, le matricule est remplacé par un HMAC-SHA256 avec un sel secret
(`PII_SALT`), et le nom, le prénom et l'email sont supprimés. Seul le compte `spark_rw` accède à Bronze, qui contient les données en
clair.

**27. Comment appliquez-vous le droit à l'oubli dans une architecture qui garde tout ?** — *Haitam*
Il faut effacer partout où la donnée a été copiée : suppression dans PostgreSQL, tombstone et compaction dans Kafka, `DELETE`
dans Bronze, Silver et Gold, puis `VACUUM` pour que le time travel ne puisse plus la retrouver. Un registre empêche de la
recharger. Vérifié : 0 valeur personnelle restante, pas même le hash. Le script `make droit-oubli` fait tout cela.

**28. Que montre OpenMetadata ?** — *Haitam*
Les 23 tables Delta lues par le connecteur Delta Lake natif et la base source. On y voit aussi les tags PII sur les colonnes
sensibles, un glossaire (MTBF, MTTR, disponibilité…), les équipes propriétaires et le lignage source → Bronze → Silver → Gold →
ML.

**29. Qui a accès à quoi ?** — *Haitam (Chouaib a la tâche « Rôles et accès » dans la répartition prévue)*
MinIO : `spark_rw` lit et écrit partout (seul sur `bronze`), `bi_ro` lit seulement `gold` (Superset), `mlflow_rw` seulement
`mlflow`. Superset : un rôle Analyste en lecture seule, sans SQL Lab. Les contrôles automatiques donnent 18/18 sur MinIO et 6/6
sur Superset.

## G. Limites et passage en production

**30. Que faudrait-il changer pour passer en production ?** — *Haitam (avec Rim pour Kafka et Chouaib pour le ML)*
Il faudrait au moins trois brokers Kafka et Spark sur un cluster (par exemple Kubernetes). Côté rétention, du stockage hiérarchisé vers S3 au lieu d'une rétention
infinie sur disque. Les secrets iraient dans un coffre (Vault) plutôt que dans `.env`, et il faudrait TLS et une authentification sur
tous les services. Pour Gold, un cube mis à jour par MERGE plutôt que réécrit. Enfin, de vraies données, avec un suivi de la dérive
du modèle.

**31. La panne de la démonstration est-elle truquée ?** — *Chouaib (avec Haitam pour le simulateur)*
C'est un mode de démonstration, et nous le présentons comme tel. `make demo-panne M=M-042` demande au simulateur une dégradation
« roulement » sur 10 minutes au lieu de 24 à 72 heures. La signature est la même que dans l'historique (vibration qui monte de
façon quadratique, température qui suit), puis la panne arrive. En revanche, le modèle, son seuil et le calcul des features ne
changent pas. Une seule chose est adaptée : l'heure en cours est estimée sur les 3 dernières minutes de relevés, au lieu
d'attendre la fin de l'heure. Sans cela, l'alerte n'apparaîtrait qu'une à deux heures plus tard. Le scoring nocturne réécrit
ensuite cette heure avec l'agrégat horaire complet. La sensibilité dépend de la machine : M-042 dépasse le seuil dès une
dégradation modérée, d'autres machines plus tard.
