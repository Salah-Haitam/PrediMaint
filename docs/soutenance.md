---
marp: true
paginate: true
title: PrediMaint — soutenance
style: |
  section { font-size: 27px; }
  section.dense { font-size: 22px; }
  section.dense h2 { margin-bottom: 0.2em; }
  section.images p { text-align: center; margin: 0.3em 0; }
  img[alt~="cadre"] { border: 1px solid #ccc; }
---

<!--
Support de soutenance (14 diapositives, ≈ 15 min + démonstration).
Export (depuis outils/livrables) : bash construire_slides.sh -> docs/soutenance.pdf et docs/soutenance.pptx.
Les images viennent de docs/captures/ (captures.mjs et mermaid-cli).
Les notes de l'orateur sont dans les commentaires HTML ; « Présente : » indique qui parle.
-->

# PrediMaint
## Maintenance prédictive de machines industrielles
### Plateforme décisionnelle Big Data, architecture Kappa

Rim ZAKI · Chouaib IKTACHE · Haitam SALAH-EDDINE
EMSI — Processus Décisionnel Big Data — décembre 2026

<!-- Présente : Haitam. Une phrase : prédire les pannes 24 h à l'avance, de l'ingestion au tableau de bord. -->

---

## 1. Le problème

- Une panne non prévue = arrêt de ligne, pièces en urgence, heures supplémentaires
- La maintenance à intervalles fixes change des pièces saines… et rate les dégradations rapides
- **Question** : *la machine va-t-elle tomber en panne dans les 24 h ?*
- **KPI** : taux de pannes, MTBF, MTTR, disponibilité, coûts — par machine, ligne, site

<!-- Présente : Haitam. -->

---

## 2. Les données

| Source | Volume | Mode |
|---|---|---|
| Historique capteurs (générateur, graine 42) | **6,46 M relevés**, 450 j, 100 machines | rejoué dans Kafka |
| Capteurs temps réel (simulateur) | ≈ 20 msg/s, ≈ 6 pannes/h | flux Kafka |
| GMAO PostgreSQL (dont techniciens = PII) | ≈ 2 900 interventions | **CDC Debezium** |

- Dégradations réalistes (24–72 h), 15 % de pannes soudaines, 0,2 % d'anomalies injectées
- Limite assumée : données synthétiques → on mesure la chaîne, pas une usine réelle

<!-- Présente : Rim. -->

---

## 3. Pourquoi Kappa ?

- Toutes nos sources sont **des événements** : capteurs horodatés, CDC… et même l'historique, **rejoué dans Kafka**
- **Une seule logique** (Spark Structured Streaming) : pas de double code batch/stream qui diverge (risque de Lambda)
- Démontré : le **rejeu** depuis l'offset 0 après un changement de logique
- Limites traitées : rétention infinie (pas de PII dans ces topics), coût du rejeu (≈ 15 min), topics CDC compactés

<!-- Présente : Haitam. Insister : l'historique ne court-circuite pas Kafka. -->

---

<!-- _class: dense images -->

## 4. Architecture

Kafka KRaft → **une** application Spark (6 requêtes) → Delta Lake sur MinIO **Bronze → Silver → Gold**
→ cube Spark SQL, MLlib + MLflow, Superset · Airflow, Prometheus/Grafana, OpenMetadata · **11 Go de RAM**

![w:1180](captures/architecture.png)

<!-- Présente : Haitam. Schéma exporté de docs/architecture.md (mermaid-cli). Suivre le chemin d'un relevé de gauche à droite. -->

---

## 5. Ingestion et médaillon

- **Bronze** : copie brute de Kafka, exactly-once — vérifié 6 457 773 = 6 457 773, 0 doublon
- **Silver** : Great Expectations **dans `foreachBatch`** → valides en Silver, rejets en **quarantaine avec la raison**
  - rejets = anomalies injectées (3 230 / 3 226 / 3 223)
  - déduplication sans état ; matricule → HMAC salé, email/nom supprimés
- **Gold** : agrégats horaires — **seul watermark** du pipeline (10 min, live)

<!-- Présente : Rim. -->

---

## 6. Le rejeu Kappa en chiffres

| | v1 | v2 |
|---|---|---|
| Règle « capteur muet » | quarantaine | gardé si **un seul** capteur manque |
| Relevés Silver | 6 444 864 | **6 448 094** (+ 3 230) |
| Taux de quarantaine | 0,200 % | 0,150 % |

`LOGIC_VERSION` + 1 → checkpoint neuf → relecture de Kafka depuis l'offset 0 → Silver et Gold reconstruits, tableau de bord à jour sans retouche

<!-- Présente : Rim. -->

---

## 7. Cube et KPI (Spark SQL)

- Étoile : 4 dimensions + `fait_interventions`
- `ROLLUP(site, ligne, machine)` — KPI recalculés **à partir des sommes**, jamais en moyennant des moyennes
- `CUBE(site, type_machine, type_panne, mois)` — 16 regroupements
- Parc : **MTTR 3,02 h · MTBF 792 h · disponibilité 99,62 %**
- Contrôle : total du cube = somme des sites = table de faits

<!-- Présente : Chouaib. -->

---

## 8. Machine Learning

- Une ligne = une machine × une heure (1,08 M lignes, **3 % de positifs**)
- Features **sans fuite** : moyennes mobiles, écarts-types, lags, tendance, z-score 7 j (test anti-fuite : 0 différence)
- Découpage **temporel** + 1 jour d'embargo ; seuil choisi sur la validation

| Test | AUC | F1 |
|---|---|---|
| Règle de référence (z-score) | 0,838 | 0,607 |
| Régression logistique | 0,926 | 0,764 |
| **GBT (champion)** | **0,929** | **0,777** |

<!-- Présente : Chouaib. Rappeler : l'accuracy n'a pas de sens ici (97 % en disant toujours « non »). -->

---

## 9. MLOps : Airflow + MLflow

`qualité → cube → features → entraînement → évaluation → enregistrement → scoring` (chaque nuit, 03:00)

- `spark-submit` depuis l'image Airflow (pas de socket Docker : accès root évité)
- **Promotion contrôlée** : AUC ≥ 0,80, F1 > référence, F1 ≥ champion − 0,01 — sinon la production ne change pas
- Scoring sur `models:/predimaint_panne_24h@champion`
- Résilience testée : Docker arrêté en plein entraînement → reprise automatique, succès

<!-- Présente : Haitam. -->

---

<!-- _class: dense images -->

## 10. MLOps en images

![cadre w:540](captures/airflow_dag_graphe.png) ![cadre w:540](captures/mlflow_registre_champion.png)

Airflow : dernière exécution, 7 tâches en succès · MLflow : version 4 = alias `champion`, seuil et métriques en tags

<!-- Présente : Haitam. Montrer l'enchaînement des tâches puis l'alias champion utilisé par le scoring. -->

---

<!-- _class: dense -->

## 11. Restitution

![bg right:42% fit](captures/superset_dashboard_analyste.png)

- **Superset** (métier) : 12 graphiques, dont le **Top 10 des machines par risque** avec le seuil ; alerte en direct avec `make demo-panne` (5 à 8 min) ; lit Gold via **DuckDB** avec un compte **lecture seule sur `gold`** ; tableau de bord versionné et réimporté automatiquement
- **Grafana** (technique) : débit Kafka, **lag du streaming** (listener Spark), valeurs capteurs en direct
- Deux publics, deux échelles de temps

<!-- Présente : Rim (Superset) puis Chouaib (Grafana). -->

---

<!-- _class: dense images -->

## 12. Gouvernance et RGPD

- **Droit à l'oubli de bout en bout** : Postgres → tombstone + compaction Kafka → Silver/Gold → Bronze → `VACUUM` du time travel
  - 0 valeur personnelle restante (ni le hash), `versionAsOf 0` impossible, registre d'effacement
- Accès : MinIO 18/18, rôle Superset **Analyste** en lecture seule (6/6)
- **OpenMetadata** : connecteur **Delta Lake natif** (23 tables), tags PII, glossaire MTBF/MTTR, propriétaires, **lignage** source → Gold

![cadre w:1050](captures/openmetadata_lignage_techniciens_zoom.png)

<!-- Présente : Haitam. Phrase clé : « Kappa garde tout ; il faut donc effacer à chaque endroit où la donnée a été copiée. » -->

---

## 13. Limites et bilan

- Données synthétiques ; 1 broker, 1 worker ; rétention infinie ; cube réécrit en entier
- Ce qui marche, mesuré : rejeu, exactly-once, qualité, ML sans fuite, promotion contrôlée, effacement RGPD vérifié
- Méthode : 12 phases, une branche et une PR chacune, tests chiffrés, journal des décisions
- Développé avec un assistant de code ; décisions, vérifications et limites : les nôtres

**Démonstration**

<!-- Présente : Haitam, puis enchaîner sur docs/demo_script.md. -->
