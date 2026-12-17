# Guide de la Phase 9 : finalisation des livrables

## Ce qui a été fait

| Livrable | Fichier | Comment le régénérer |
|---|---|---|
| Captures des interfaces (15) | `docs/captures/*.png` | `make captures` (profil `full`), `make captures-governance` (après `make governance`) |
| Schéma d'architecture | `docs/captures/architecture.png` | `make schema` |
| Rapport PDF (21 pages) et Word | `docs/rapport/rapport.pdf`, `rapport.docx` | `make rapport` |
| Conformité au cahier des charges | `docs/rapport/conformite_cdc.md` | à la main (numéros de page) |
| Diapositives (14) | `docs/soutenance.pdf`, `soutenance.pptx` | `make slides` |
| Questions du jury (30) | `docs/questions_jury.md` | — |
| Ce qui reste à faire par le trinôme | `docs/checklist_finale.md` | — |

Les outils sont dans `outils/livrables/` : Playwright (captures), mermaid-cli (schéma), Marp (diapositives), pandoc et pypdf
(rapport). On les installe une fois avec `make livrables-outils` ; `node_modules/`, `.venv/` et `build/` ne sont pas versionnés.

## Les captures

| Fichier | Ce qu'il montre |
|---|---|
| `superset_dashboard_analyste.png` | tableau de bord métier, connecté avec le rôle **Analyste** (lecture seule) |
| `grafana_supervision_temps_reel.png` | débit Kafka, lag et lots du streaming, capteurs en direct |
| `mlflow_experience_runs.png`, `mlflow_registre_champion.png` | les runs d'entraînement ; la version 3 avec l'alias `champion` |
| `airflow_dag_grille.png`, `airflow_dag_graphe.png` | exécutions du DAG ; la dernière, 7 tâches en succès |
| `spark_streaming_requetes.png`, `spark_executors.png` | les 6 requêtes de l'application streaming ; ses executors |
| `openmetadata_silver_techniciens_tags.png` | table Silver, hash du matricule tagué PII et relié au glossaire |
| `openmetadata_source_techniciens_pii.png` | table source : colonnes personnelles taguées `PII.Sensitive` |
| `openmetadata_lignage_*.png` (et `_zoom`) | lignage source → Bronze → Silver → Gold (→ features → prédictions) |
| `openmetadata_glossaire.png` | glossaire MTBF, MTTR, disponibilité… |

Le script de capture échoue si une page montre une erreur, « No data » ou une page de connexion. Cette vérification a révélé un
vrai défaut, invisible par l'API : la mise en page du tableau de bord Superset était cassée après le réimport automatique (voir
`docs/notes_rapport.md`, Phase 9).

## Démontrer

```bash
make captures                 # ≈ 2 min, plateforme full démarrée
make rapport                  # ≈ 1 min : PDF (deux passages) puis Word
make slides                   # ≈ 10 s
```

## Questions possibles du jury

- *Le rapport fait 21 pages, le cahier des charges en demande 15 à 20 ?* — La page de titre, la table des matières et les annexes
  sont comptées. Le contenu (§ 1 à 11) tient en 18 pages.
- *Pourquoi « Machines en alerte » vaut 0 ?* — Le seuil du champion (≈ 0,96) maximise le F1 en validation ; aucune machine ne
  le dépasse sur la dernière heure scorée. Le classement des machines à risque reste exploitable (`docs/questions_jury.md`, Q19).
- *Comment être sûr que le rapport et le code disent la même chose ?* — Les chiffres viennent des contrôles `make verif-*` ;
  `conformite_cdc.md` relie chaque exigence à une section et à un fichier du dépôt.
