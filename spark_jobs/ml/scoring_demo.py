"""
SCORING DE DÉMONSTRATION (« quasi temps réel ») : rend la prédiction visible pendant la soutenance.

Pourquoi : le pipeline normal est HORAIRE. Une heure live n'arrive dans gold/mesures_horaires
qu'une fois close (fenêtre d'1 h + watermark de 10 min), puis le DAG nocturne calcule les
features et score. Une panne lancée en démo ne serait donc visible qu'une à deux heures plus tard.

Ce que fait ce job, en boucle (toutes les --intervalle-s secondes, pendant --duree-min minutes) :
  1. les dernières heures de chaque machine viennent de gold/mesures_horaires (comme le batch) ;
  2. l'HEURE EN COURS est ESTIMÉE à partir des relevés Silver live des --fenetre-min dernières
     minutes (moyenne, écart-type, nombre de relevés : mêmes colonnes qu'une heure de Gold) ;
  3. les features sont calculées par features.construire() : MÊME logique que l'entraînement
     (fenêtres glissantes sur le passé, lags, z-score 7 j, temps depuis la dernière panne) ;
  4. le modèle « champion » du registre MLflow (ou la version figée par make freeze-demo, alias
     « demo ») score l'heure en cours ; l'alerte utilise SON seuil ;
  5. MERGE dans gold/predictions (même clé que le scoring nocturne : machine, heure, version du
     modèle). Superset affiche la dernière heure de chaque machine : l'alerte apparaît.

Limite assumée (démo) : l'heure en cours est estimée sur quelques minutes, pas sur une heure
complète. Le scoring nocturne réécrit ensuite cette heure avec l'agrégat horaire définitif.

Lancement : make demo-score [M=M-042]   (ou make demo-panne M=M-042, qui lance aussi la panne)
Responsable : Haitam SALAH-EDDINE (avec assistant)
"""
from __future__ import annotations

import argparse
import time

from mlflow.exceptions import MlflowException
from mlflow.tracking import MlflowClient
from pyspark.sql import Window
from pyspark.sql import functions as F

from common import config
from ml import features
from ml.entrainement import preparer_mlflow_spark
from ml.scoring import champion, charger_champion, ecrire, predire

CAPTEURS = features.CAPTEURS
ALIAS_GEL = "demo"          # alias MLflow posé par make freeze-demo (scripts/gel_demo.sh)


def heure_en_cours(spark, fenetre_min: int):
    """Estimation de l'heure en cours de chaque machine : relevés Silver live des dernières minutes."""
    silver = (spark.read.format("delta").load(config.table_silver("capteurs"))
              .filter((F.col("source") == config.TOPIC_LIVE)
                      & (F.col("logic_version") == config.logic_version())
                      # élagage des partitions : mois courant (et précédent, autour du 1er du mois)
                      & (F.col("mois") >= F.date_format(F.current_timestamp() - F.expr("INTERVAL 1 HOUR"), "yyyy-MM"))
                      & (F.col("event_ts") >= F.current_timestamp() - F.expr(f"INTERVAL {fenetre_min} MINUTES"))))
    return (silver.groupBy("machine_id")
            .agg(F.count("*").alias("nb_releves"),
                 *[F.avg(c).alias(f"{c}_moy") for c in CAPTEURS],
                 *[F.stddev(c).alias(f"{c}_ecart_type") for c in CAPTEURS])
            .withColumn("heure", F.date_trunc("hour", F.current_timestamp()))
            .withColumn("source", F.lit("demo_heure_en_cours")))


def heures_passees(spark, nb_heures: int):
    """Les nb_heures dernières heures CLOSES de chaque machine (assez pour les fenêtres de 168 h)."""
    # 60 jours suffisent (historique de novembre + heures live) : on ne relit pas tout l'historique
    mesures = (features.mesures_par_heure(spark, depuis=F.current_timestamp() - F.expr("INTERVAL 60 DAYS"))
               .filter(F.col("heure") < F.date_trunc("hour", F.current_timestamp())))
    rang = F.row_number().over(Window.partitionBy("machine_id").orderBy(F.desc("heure")))
    return mesures.withColumn("r", rang).filter(F.col("r") <= nb_heures).drop("r")


def main() -> None:
    p = argparse.ArgumentParser(description="Scoring de démonstration de l'heure en cours (boucle)")
    p.add_argument("--machine", default="", help="machine suivie (affichée à chaque cycle)")
    p.add_argument("--intervalle-s", type=int, default=30)
    p.add_argument("--duree-min", type=float, default=12.0)
    p.add_argument("--fenetre-min", type=int, default=3, help="relevés live utilisés pour l'heure en cours")
    p.add_argument("--heures", type=int, default=200, help="heures passées gardées par machine")
    p.add_argument("--depuis", type=float, default=0.0, help="instant (epoch) de la commande de panne")
    p.add_argument("--arret-sur-alerte", action="store_true", help="s'arrête quand la machine suivie est en alerte")
    a = p.parse_args()

    spark = config.session("ml-scoring-demo")
    preparer_mlflow_spark(spark)
    # Plateforme gelée pour la soutenance (make freeze-demo) : l'alias « demo » fixe la version
    # utilisée, même si une exécution nocturne promeut entre-temps un autre champion.
    try:
        version, seuil = champion(MlflowClient(), ALIAS_GEL)
        origine = f"version figée par make freeze-demo (alias « {ALIAS_GEL} »)"
    except MlflowException:
        version, seuil = champion(MlflowClient())
        origine = "alias « champion » (plateforme non gelée)"
    modele = charger_champion(spark, version.version)
    print(f"[démo] modèle : {origine}", flush=True)
    feats = features.colonnes_features()
    debut = a.depuis or time.time()
    print(f"[démo] modèle v{version.version} ({version.tags.get('algorithme')}), seuil d'alerte {seuil:.3f} ; "
          f"heure en cours estimée sur {a.fenetre_min} min de relevés ; un cycle toutes les {a.intervalle_s} s",
          flush=True)

    fin = time.time() + a.duree_min * 60
    while time.time() < fin:
        t_cycle = time.time()
        courante = heure_en_cours(spark, a.fenetre_min)
        mesures = heures_passees(spark, a.heures).unionByName(courante)
        lignes = (features.construire(spark, mesures=mesures)
                  .filter((F.col("source") == "demo_heure_en_cours") & (F.col("en_arret") == 0))
                  .fillna(0.0, subset=feats))
        preds = predire(spark, modele, lignes, version, seuil).persist()
        ecrire(spark, preds)

        top = preds.orderBy(F.desc("probabilite_panne_24h")).select(
            "machine_id", "probabilite_panne_24h", "alerte").limit(5).collect()
        suivie = [r for r in preds.filter(F.col("machine_id") == a.machine).collect()] if a.machine else []
        preds.unpersist()
        ecoule = time.time() - debut
        texte_top = ", ".join(f"{r.machine_id} {r.probabilite_panne_24h:.3f}" for r in top)
        if suivie:
            r = suivie[0]
            print(f"[démo] +{ecoule / 60:4.1f} min | {a.machine} : probabilité {r.probabilite_panne_24h:.3f} "
                  f"(seuil {seuil:.3f}) -> alerte {r.alerte.upper()} | top 5 : {texte_top} "
                  f"| cycle {time.time() - t_cycle:.0f} s", flush=True)
            if r.alerte == "oui" and a.arret_sur_alerte:
                print(f"[démo] ALERTE écrite dans gold/predictions {ecoule / 60:.1f} min après la commande. "
                      f"Superset : rafraîchir le tableau de bord (cache ≤ 30 s).", flush=True)
                break
        else:
            print(f"[démo] +{ecoule / 60:4.1f} min | top 5 : {texte_top} | cycle {time.time() - t_cycle:.0f} s",
                  flush=True)
        time.sleep(max(0.0, a.intervalle_s - (time.time() - t_cycle)))
    spark.stop()


if __name__ == "__main__":
    main()
