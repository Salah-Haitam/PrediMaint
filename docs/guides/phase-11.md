# Guide Phase 11 : Grafana corrigé et mode soutenance (gel)

> Pour : le trinôme, avant la soutenance.

## 1. Grafana

Ce qui a changé :

- le panneau « Secondes depuis la dernière activité du streaming (max) » compte aussi les événements « idle » de Spark.
  Une requête saine sans nouvelle donnée n'apparaît plus bloquée. Couleurs : vert, orange au-delà de 4 min, rouge au-delà de 10 min ;
- la fenêtre par défaut passe à 15 min ;
- le tableau de bord est régénéré par `python monitoring/generer_dashboard_grafana.py`, puis provisionné au démarrage de Grafana.

Vérifier :

```bash
bash scripts/compose.sh restart grafana      # le tableau de bord revient à l'identique (provisionnement)
cd outils/livrables && node captures.mjs grafana
```

La capture refuse de se prendre dans trois cas :

- les 3 sources (Kafka, streaming, simulateur) ne sont pas `up` depuis 5 min ;
- un panneau affiche « No data » ;
- la page montre une erreur.

Pour des courbes pleines, attendre 15 min après un redémarrage.

## 2. Mode soutenance : gel de la plateforme

| Commande | Effet |
|---|---|
| `make freeze-demo` | DAG nocturne en pause ; alias MLflow `demo` posé sur la version actuelle du champion ; refus si une exécution du DAG est en cours |
| `make unfreeze-demo` | alias `demo` retiré ; DAG réactivé (Airflow peut lancer aussitôt la dernière échéance de 03:00 manquée) |
| `make demo` (étape 6) | affiche `PLATEFORME GELÉE … version N (seuil …)` ou `PLATEFORME NON GELÉE`, puis le champion actuel |

Le scoring de démonstration (`make demo-panne`, `make demo-score`) utilise la version de l'alias `demo` quand il existe. Sa
première ligne l'indique : `[démo] modèle : version figée par make freeze-demo (alias « demo »)`.

## La veille de la soutenance

1. `make demo`, puis `make airflow-run` si l'on veut un modèle tout frais. Attendre la fin du DAG.
2. `make freeze-demo`.
3. Mesurer le délai sur les 3 machines, l'une après l'autre (≈ 10 min chacune) :
   `make demo-panne M=M-042`, puis `M=M-061`, puis `M=M-010`.
   Noter chaque délai, et garder pour le jour J la machine la plus rapide.
4. Le jour J, `make demo` doit afficher `PLATEFORME GELÉE` avec la même version.
5. Après la soutenance : `make unfreeze-demo`.

## Mesure du 18/12 (plateforme gelée sur la v4, seuil 0,955)

Les 3 pannes ont été forcées en même temps, avec un seul scoring de démo :

| Machine | Alerte écrite dans Gold | Probabilité |
|---|---|---|
| M-010 | + 5,5 min | 0,972 |
| M-061 | + 6,5 min | 0,964 |
| M-042 | + 8,1 min | 0,957 (panne de démo 1 h plus tôt : moins sensible) |

La panne survient à + 10 min dans les 3 cas. Pour la soutenance, prendre la machine la plus rapide le jour de la mesure, sans
panne récente.
