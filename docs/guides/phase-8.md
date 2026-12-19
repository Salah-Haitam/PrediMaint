# Guide Phase 8 : intégration, `make demo` et livrables

> Pour : tout le trinôme, en préparation de la soutenance.
> Réalisé par : Haitam avec un assistant de code.

## 1. L'idée en une phrase

Rendre la plateforme **démontrable par n'importe quel membre, en une commande**, et rassembler tout ce qui sera remis : rapport,
diapositives, script de démonstration, fiches de contribution et de proposition.

## 2. Exemple concret

Le matin de la soutenance, sur un PC où la plateforme tournait la veille :

```text
$ make demo
=== 1. Configuration (.env) et images ===            images présentes
=== 2. Démarrage du profil full et de l'ingestion ===
=== 3. Attente des healthchecks ===                  15 services (healthy)
=== 4. Historique capteurs dans Kafka ===            déjà chargé : 6457773 messages
=== 5. Application streaming : retard ===            lag total = 0 message(s)
=== 6. Modèle champion ===                           predimaint_panne_24h version 3
=== 7. Contrôles rapides de sécurité ===             matrice des droits conforme ; rôle Analyste en lecture seule
=== 8. Bilan ===                                     adresses des interfaces
```

Durée : 40 secondes. Sur une machine neuve, la même commande génère et rejoue l'historique, puis lance le premier entraînement
(≈ 45 min).

## 3. Le schéma

```mermaid
flowchart TD
  A[make demo] --> B{.env et images ?}
  B -- non --> B1[make env / build] --> C
  B -- oui --> C[profil full + ingestion]
  C --> D[healthchecks]
  D --> E{historique dans Kafka ?}
  E -- non --> E1[generate-history + load-history] --> F
  E -- oui --> F[lag du streaming]
  F --> G{champion MLflow ?}
  G -- non --> G1[DAG Airflow] --> H
  G -- oui --> H[contrôles d'accès]
  H --> I[bilan + adresses]
```

## 4. Les livrables et leur rôle

| Fichier | Pour qui | Contenu |
|---|---|---|
| `docs/rapport/rapport.md` | jury, enseignant | rapport technique : problématique, architecture, choix, ML, gouvernance, limites |
| `docs/soutenance.md` | jury | 13 diapositives (Marp), avec qui présente quoi |
| `docs/demo_script.md` | le trinôme | déroulé minuté sur 12 min, préparation de la veille, plan B à chaque étape |
| `docs/fiche_contribution.md` | enseignant | qui a fait quoi, tâche par tâche, et la part de l'assistant de code |
| `docs/fiche_proposition.md` | enseignant | la fiche d'une page demandée pour valider le sujet |

**À faire par chaque membre avant la remise** :

- relire et compléter ses sections du rapport et sa partie de la fiche de contribution ;
- répéter ses diapositives avec le guide de la phase correspondante.

## 5. Lancer

```bash
make demo                                  # plateforme prête
npx @marp-team/marp-cli docs/soutenance.md --pptx            # diapositives PowerPoint
pandoc docs/rapport/rapport.md -F mermaid-filter -o rapport.docx   # rapport Word (voir docs/rapport/README.md)
```

## 6. Démontrer

Suivre `docs/demo_script.md`. La veille, enregistrer une vidéo de la démonstration et préparer les journaux de `make droit-oubli` et
des contrôles dans `preuves/` (non versionné).

## 7. Questions probables du jury (vue d'ensemble)

**1. Qu'est-ce qui prouve que votre plateforme fonctionne, au-delà de la démonstration ?**
Des contrôles chiffrés et rejouables, à chaque couche :

- Bronze = Kafka à l'offset près ;
- rejets de qualité = anomalies injectées ;
- Gold = Silver ;
- test anti-fuite des features ;
- règles de promotion du modèle ;
- effacement RGPD vérifié, avec un contrôle positif ;
- matrices d'accès.

Ce sont les cibles `make verif-*`.

**2. Quelle a été la plus grande difficulté ?**
La mémoire. Tout devait tenir dans 11 Go. Plusieurs incidents réels (métaspace du driver, executors à 1,5 Go au lieu de 1 Go,
entraînement tué dans Airflow) ont été diagnostiqués avec les compteurs des conteneurs, puis corrigés par des plafonds explicites. Le
budget a été rééquilibré en restant à 10,98 Go. Chaque correction est documentée dans `docs/notes_rapport.md`.

**3. Que changeriez-vous pour une mise en production ?**

- Kafka sur 3 brokers, avec du *tiered storage* ;
- Spark sur Kubernetes ;
- de vraies données et un étiquetage des pannes par les techniciens ;
- le sel de pseudonymisation dans un coffre-fort ;
- une rétention Delta courte ;
- un cube incrémental ;
- OpenMetadata alimenté automatiquement (OpenLineage).

**4. Comment avez-vous utilisé l'assistant de code, et que maîtrisez-vous vraiment ?**
L'assistant a écrit une grande partie du code à partir de nos décisions, consignées dans `CONTEXTE_PROJET.md`. Chaque phase a été testée, et
chaque choix est justifié dans les notes et les guides. La fiche de contribution indique honnêtement qui a fait quoi. Chaque membre
présente les parties de son volet, et doit pouvoir les expliquer sans le code sous les yeux.

**5. Pourquoi tant de scripts `make` ?**
Pour que la plateforme soit **reproductible** : versions figées dans un seul fichier, secrets générés, données déterministes
(graine 42), et une commande par action. N'importe quel membre, ou le jury, obtient le même résultat sur sa machine.
