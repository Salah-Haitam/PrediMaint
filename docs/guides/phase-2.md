# Guide Phase 2 : Silver (nettoyer, contrôler, pseudonymiser)

> Pour : Rim (Silver et Great Expectations), Chouaib (relecture) et tout le trinôme.
> Réalisé par : Haitam avec un assistant de code (Silver + GE + quarantaine, tâche prévue pour Rim ; pseudonymisation, tâche de Haitam).

## 1. L'idée en une phrase

Silver prend les messages bruts du journal Kafka et ne garde que des lignes **propres** : bien typées, sans doublon, avec des valeurs
plausibles et **sans aucune donnée personnelle en clair**. Les lignes douteuses ne sont pas jetées : elles vont en **quarantaine**
avec la raison du rejet.

## 2. Ce qui se passe pour chaque micro-batch (toutes les 20 s)

| Étape | Exemple | Résultat |
|---|---|---|
| 1. Typage | `"event_ts":"2025-09-06T23:59:43.335Z"` devient un vrai timestamp | colonnes typées |
| 2. JSON illisible | message tronqué | quarantaine `json_invalide` |
| 3. Doublon | le même relevé `M-042-1757203183335` reçu deux fois | le 2ᵉ va en quarantaine `doublon` |
| 4. Great Expectations | `"temperature_c":999.0` | quarantaine `hors_plage:temperature_c` |
| | `"vibration_mm_s":null` | quarantaine `valeur_manquante:vibration_mm_s` |
| | `"machine_id":"M-999"` (absente du référentiel) | quarantaine `machine_inconnue` |
| 5. Écriture | le reste | `silver/capteurs` (partitionné par mois) |

Une ligne peut avoir plusieurs raisons : `hors_plage:temperature_c;valeur_manquante:vibration_mm_s`.

**Pseudonymisation (table techniciens).**

| Bronze (accès réservé à `spark_rw`) | Silver |
|---|---|
| `matricule = TEC-10037` | `matricule_hash = 9f2c…` (64 caractères) |
| `nom = Lahlou`, `prenom = Imane` | supprimés |
| `email = imane.lahlou1@predimaint.ma` | supprimé |

Le hash est un **HMAC-SHA256 avec un sel secret** (`PII_SALT`, dans `.env`). Le même matricule donne toujours le même hash, donc on
peut compter les interventions par technicien. Sans le sel, on ne peut pas retrouver le matricule, même en essayant les
90 000 matricules possibles.

## 3. Schéma

```mermaid
flowchart LR
  K[["Kafka<br/>iot.sensors.*"]] --> T["typage JSON"]
  T --> D{"doublon ?<br/>(event_id)"}
  D -- oui --> Q[("quarantine/capteurs<br/>+ raison_rejet")]
  D -- non --> GE{"Great Expectations<br/>(quality/suites.py)"}
  GE -- "règle violée" --> Q
  GE -- "OK" --> S[("silver/capteurs")]
  KC[["Kafka<br/>maintenance.public.*"]] --> L["dernier état par clé"]
  L --> P["pseudonymisation<br/>techniciens"]
  L --> GI{"GE interventions"}
  GI -- "règle violée" --> QI[("quarantine/interventions")]
  P --> M["MERGE Delta"]
  GI -- OK --> M
  M --> SD[("silver/machines, techniciens,<br/>pieces, interventions")]
  KC -. "référentiel des machines" .-> GE
```

## 4. Tables produites

| Table | Contenu | Clé |
|---|---|---|
| `silver/capteurs` | relevés valides typés + `mois`, `source`, coordonnées Kafka, `logic_version` | `event_id` |
| `silver/machines`, `silver/pieces` | dernier état de la table Postgres | `machine_id`, `piece_id` |
| `silver/techniciens` | `technicien_id`, `site`, `matricule_hash` (rien d'autre) | `technicien_id` |
| `silver/interventions` | dernier état + `cout_total` et `duree_min` | `intervention_id` |
| `quarantine/capteurs`, `quarantine/interventions` | lignes rejetées + `raison_rejet` + `rejet_ts` + message brut | — |

## 5. Lancer

```bash
make up && make ingestion        # si ce n'est pas déjà fait (Phase 1)
make streaming                   # Bronze + Silver dans la même application
make test-silver                 # test unitaire des règles GE et du hash (jeu de données fixe)
make verif-silver                # test complet sur les vraies données
```

Les règles de qualité sont dans `quality/suites.py`, et le moteur qui les exécute dans `foreachBatch` est
`spark_jobs/silver/validation.py`.

## 6. Démontrer (2 minutes)

1. `make logs S=spark-streaming` montre une ligne par lot :
   `[SILVER capteurs] lot 14 : 299997 messages, rejets GE {'machine_inconnue': 3224, 'hors_plage:temperature_c': 41, ...}`.
2. `make verif-silver` affiche :
   - conservation : Silver + quarantaine = 6 457 773 messages de l'historique ;
   - quarantaine ≈ 0,2 % ;
   - nombre de rejets par type égal aux anomalies injectées par le générateur ;
   - aucun doublon, aucune donnée personnelle en clair.
3. Montrer `quality/suites.py` : une règle = une ligne lisible.

## 7. Questions probables du jury

**1. Pourquoi une quarantaine plutôt que supprimer les lignes invalides ?**
On ne perd rien. On peut compter les erreurs par capteur ou par machine (un capteur qui renvoie souvent des valeurs absurdes est
lui-même un signal de panne), corriger une règle trop stricte, puis rejouer.

**2. Comment Great Expectations sait-il quelle ligne est fausse ?**
On l'exécute dans `foreachBatch` avec le moteur Spark et `result_format=COMPLETE` en indiquant `event_id` comme colonne d'index.
Pour chaque règle en échec, GE renvoie la liste des `event_id` fautifs. On les joint au lot pour séparer les lignes valides et les
lignes rejetées.

**3. Comment éliminez-vous les doublons sans watermark ?**
- Dans un lot : on garde le premier message de chaque `event_id`.
- Entre lots : on cherche l'`event_id` dans Silver, seulement dans les partitions des mois concernés.

  Il n'y a pas d'état en mémoire qui grossirait sans fin, et aucune donnée n'est jetée pour cause de retard : le watermark est
  réservé à Gold.

**4. Le hash du matricule est-il vraiment protecteur ?**
Un SHA-256 simple ne suffirait pas : il n'y a que 90 000 matricules possibles, on les hacherait tous en une seconde. On utilise
donc un HMAC avec un sel secret stocké dans `.env`, et ce sel n'apparaît pas dans le plan Spark. C'est une **pseudonymisation**,
pas une anonymisation : avec le sel et Bronze, on peut ré-identifier la personne. C'est pour cela que Bronze est réservé à
`spark_rw`.

**5. Pourquoi Silver lit-il Kafka et non Bronze ?**
Pour le rejeu Kappa : quand on change une règle (dans `quality/suites.py`), on incrémente `LOGIC_VERSION`. Le checkpoint change, et
Silver relit Kafka depuis l'offset 0. Bronze reste une archive brute qui ne change jamais.
