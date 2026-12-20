# Guide Phase 10 : prédiction visible en direct

> Pour : le trinôme, avant la soutenance. Ce guide explique le **mode de démonstration** qui rend une alerte visible en
> quelques minutes. Ce n'est pas le fonctionnement normal de la plateforme : en temps normal, le scoring est nocturne.

## Ce qui a été ajouté

| Fichier | Rôle |
|---|---|
| `data_generator/demo_panne.py` | dépose une commande « dégrade la machine M pendant N s » lue par le simulateur |
| `data_generator/simulateur_iot.py` | lit les commandes à chaque tick ; même signature de panne qu'une panne naturelle, en accéléré |
| `spark_jobs/ml/scoring_demo.py` | scoring toutes les 30 s de l'heure en cours (3 dernières minutes de Silver) avec le champion |
| `spark_jobs/ml/scoring.py`, `features.py` | fonctions réutilisées (`champion`, `predire`, `ecrire`, `mesures_par_heure`) |
| `superset/creer_dashboard.py` + ZIP | graphique « Top 10 des machines par risque » avec le seuil ; cache de 30 s ; rafraîchissement toutes les 60 s |

## Commandes

```bash
make demo-panne M=M-042                 # TYPE=roulement DUREE=600 par défaut ; s'arrête à l'alerte (12 min au plus)
make demo-panne M=M-061 TYPE=roulement  # machine de secours
make demo-score M=M-042                 # scoring de démonstration seul (12 min), sans panne forcée
```

Sortie attendue (second terminal) :

```
[démo] + 4.3 min | M-042 : probabilité 0.846 (seuil 0.956) -> alerte NON | top 5 : M-042 0.846, ...
[démo] + 4.8 min | M-042 : probabilité 0.971 (seuil 0.956) -> alerte OUI | ...
[démo] ALERTE écrite dans gold/predictions 4.8 min après la commande.
```

Ensuite, dans Superset, cliquer sur « Rafraîchir » (ou attendre 60 s). Le compteur « Machines en alerte » passe à 1, et M-042
dépasse la ligne du seuil dans le Top 10.

## Vérifier

- Délai d'alerte : **5 à 8 min** selon la machine (essais : + 4,7 / 4,8 min sur M-042 avec le champion v3, + 6,5 min sur M-061
  avec le champion v4) ; panne à + 10 min. Le délai dépend du champion : refaire la mesure la veille de la soutenance.
- Superset redémarré (réimport du ZIP) : mise en page intacte, Top 10 compris.
- La panne crée une intervention dans Postgres (CDC visible, `docker compose logs intervention-writer`).

## Précautions

- Ne pas réutiliser une machine dans la même heure d'horloge après sa panne.
- Le scoring de démonstration utilise `spark-client` (1,5 Go, profil `tools`) et 2 cœurs : ne pas lancer le DAG en même temps.
- Explications pour le jury : `docs/questions_jury.md` (Q19 sur le seuil, Q31 sur la panne de démonstration).
