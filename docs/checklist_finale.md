# Checklist finale : ce qui reste à faire par le trinôme

Le code, les tests, les captures, le rapport (PDF et Word), les diapositives et la préparation de l'oral sont dans le dépôt.
Les points ci-dessous ne peuvent être faits **que par des humains** : relire, signer, répéter, tester sur une autre machine.
Cochez chaque case dans une PR (ou directement sur GitHub) quand c'est fait.

Dépôt : https://github.com/Salah-Haitam/PrediMaint — toutes les PR du dépôt.

---

## 1. Relectures sur GitHub (Rim et Chouaib)

Toutes les PR ont été ouvertes et fusionnées depuis le compte de Haitam, et **aucune relecture n'est enregistrée sur GitHub**.
Pour chaque PR, ouvrir l'onglet *Files changed*, lire le code de sa tâche, puis laisser une **vraie relecture** : *Review
changes* → commentaire, avec ce qui a été compris, testé, et les questions ou remarques. Une PR fusionnée peut toujours recevoir
des commentaires de relecture.

### Rim ZAKI (`Rimzaky19`) : ingestion, lakehouse et qualité

Tâches prévues pour Rim (réalisées par Haitam avec un assistant ; à relire en priorité) :

- [ ] PR #2 : Bronze en streaming (`spark_jobs/bronze/`, `spark_jobs/streaming_app.py`)
- [ ] PR #3 : Silver + Great Expectations + quarantaine (`spark_jobs/silver/`, `quality/suites.py`)
- [ ] PR #4 : démo du rejeu Kappa (`scripts/replay.sh`, règle v2 dans `quality/suites.py`)
- [ ] PR #5 : modèle 2 + comparaison (`spark_jobs/ml/entrainement.py`)
- [ ] PR #7 : dashboard Superset (`superset/creer_dashboard.py`)
- [ ] PR #8 : droit à l'oubli (`governance/droit_oubli.py`, `scripts/droit_oubli.sh`)

Relectures prévues pour Rim (marquées « après coup » dans le journal) :

- [ ] PR #1 (générateurs), PR #2 (CDC), PR #3 (pseudonymisation), PR #5 (features + modèle 1), PR #6 (DAG Airflow)

### Chouaib IKTACHE (`shovelbovel`) : analytics et ML

Tâches prévues pour Chouaib (réalisées par Haitam avec un assistant ; à relire en priorité) :

- [ ] PR #2 : schéma Postgres + connecteur Debezium (`data_generator/schema_maintenance.sql`, `ingestion/`)
- [ ] PR #4 : Gold, cube et KPI (`spark_jobs/gold/cube.py`)
- [ ] PR #5 : features + modèle 1 (`spark_jobs/ml/features.py`, `spark_jobs/ml/entrainement.py`)
- [ ] PR #7 : Grafana + Prometheus (`monitoring/`, `spark_jobs/common/metriques.py`)
- [ ] PR #8 : rôles et accès (`superset/roles.py`, `scripts/verif_acces_minio.sh`)

Relectures prévues pour Chouaib (marquées « après coup » dans le journal) :

- [ ] PR #3 (Silver), PR #4 (rejeu), PR #5 (modèle 2, MLflow), PR #8 (OpenMetadata)

### Tous

- [ ] PR #10 (finalisation) : relire les livrables (rapport, diapositives, questions du jury, cette checklist)
- [ ] Mettre à jour le journal de `CLAUDE.md` (colonne « Relu par ») une fois les relectures faites

## 2. Lire les guides de ses phases

Chaque guide explique ce qui a été fait, comment le tester et quoi répondre à l'oral.

- [ ] **Rim** : `docs/guides/phase-1.md` (Bronze), `phase-2.md` (Silver, GE), `phase-3.md` (rejeu), `phase-4.md` (modèle 2),
      `phase-6.md` (Superset), `phase-7.md` (droit à l'oubli)
- [ ] **Chouaib** : `docs/guides/phase-1.md` (CDC), `phase-3.md` (cube), `phase-4.md` (features, modèles), `phase-6.md`
      (Grafana), `phase-7.md` (rôles et accès)
- [ ] **Haitam** : `phase-5.md`, `phase-7.md` (OpenMetadata), `phase-8.md`
- [ ] **Tous** : `docs/questions_jury.md` ; chacun prépare à voix haute les réponses qui lui sont attribuées

## 3. Fiche de contribution (`docs/fiche_contribution.md`)

La section 2 (réalisation effective) dit honnêtement qui a écrit quoi d'après l'historique Git. La section 4 décrit la contribution de chaque membre.

- [x] Section de **Rim** remplie : participation, appropriation des parties, ce qu'elle présente à l'oral
- [x] Section de **Chouaib** remplie, de la même façon
- [x] Section de **Haitam** complétée
- [ ] Les trois signent la section 6, à la main, sur la version imprimée

## 4. Rapport et diapositives

- [ ] Chacun relit dans `docs/rapport/rapport.md` les sections de ses tâches (voir `docs/rapport/conformite_cdc.md`) et
      corrige si besoin
- [x] Régénérer le PDF et le Word après toute modification :
      `outils/livrables/.venv/Scripts/python outils/livrables/construire_rapport.py`, puis mettre à jour les numéros de page de
      `conformite_cdc.md`
- [ ] Ouvrir `rapport.docx` dans Word : accepter la mise à jour des champs (table des matières), ajouter le logo EMSI sur la
      page de titre si l'école l'exige, vérifier le nombre de pages
- [ ] Relire `docs/soutenance.pdf` (14 diapositives) ; régénérer avec `bash outils/livrables/construire_slides.sh`

## 5. Test d'installation sur un autre PC

But : prouver que le dépôt fonctionne **en suivant seulement le README**, sans l'aide de celui qui l'a écrit.

- [ ] Sur le PC de Rim ou de Chouaib : `git clone`, puis suivre `README.md` mot pour mot
      (prérequis, `.wslconfig`, `.env`, `make generate-data`, `make demo`)
- [ ] Noter chaque blocage (commande manquante, message peu clair, temps d'attente) et corriger le README dans une PR
- [ ] Vérifier `make verif-bronze`, `make verif-silver`, `make verif-gold`, `make verif-ml` sur cette machine
- [ ] Noter la durée totale (premier téléchargement des images compris) pour la donner au jury

## 6. Répétition et plan B

- [ ] Répétition complète **à trois**, chronométrée : 15 min de présentation (qui présente quoi : commentaires de
      `docs/soutenance.md`) puis la démonstration de `docs/demo_script.md`
- [ ] La veille : `make freeze-demo`, puis mesurer le délai de `make demo-panne` sur M-042, M-061 et M-010 (noter chaque délai ;
  garder la machine la plus rapide) ; le jour J, `make demo` doit afficher « PLATEFORME GELÉE » et la même version du champion
  (déjà fait le 18/12 sur le poste de Haitam : gel sur la v4, M-010 5,5 min, M-061 6,5 min, M-042 8,1 min ; à refaire la veille)
- [ ] Après la soutenance : `make unfreeze-demo`
- [ ] Répéter la panne de démonstration : `make demo-panne M=M-042` lancée à 0:30, alerte visible dans Superset avant 8:30
  (5 à 7 min mesurées) ; noter le délai obtenu sur le PC de la soutenance
- [ ] Répéter les transitions entre orateurs et les questions de `docs/questions_jury.md`
- [ ] Enregistrer la **vidéo de secours** de la démonstration (ingestion → Bronze/Silver/Gold → Superset → Grafana →
      MLflow → OpenMetadata). Les captures de `docs/captures/` servent aussi de plan B
- [ ] La veille : `make demo`, puis vérifier les interfaces (Superset, Grafana, MLflow, Airflow, Spark)

## 7. Rendu

- [x] Rendre le dépôt accessible au professeur : le dépôt est **public**
- [x] Vérifier qu'aucun secret n'est versionné (`.env` est ignoré ; seul `.env.example` est dans le dépôt) : contrôlé avant
      chaque commit et avant chaque version (v1.0 à v1.2)
- [ ] Déposer le rapport (PDF), les diapositives (PDF ou PPTX) et la fiche de contribution signée selon les consignes du module
