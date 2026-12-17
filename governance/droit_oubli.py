"""
DROIT À L'OUBLI (RGPD, article 17) : partie Spark de la procédure scripts/droit_oubli.sh.

Ce que fait la procédure complète pour un technicien T :
  1. source : T est inscrit dans le registre droits_oubli puis supprimé de Postgres
     (les interventions passent à technicien_id = NULL : ON DELETE SET NULL) ;
  2. le CDC Debezium propage la suppression : événement « d » + TOMBSTONE (valeur nulle)
     sur le topic compacté maintenance.public.techniciens ; l'application streaming
     supprime T de Silver (version courante) et le cube Gold est recalculé sans lui ;
  3. CE SCRIPT (application streaming arrêtée : fenêtre de maintenance) :
       attendre  : vérifie que le streaming a bien propagé la suppression (Silver, Gold) ;
       effacer   : DELETE de T dans ce que le pipeline ne réécrit pas :
                     - Bronze cdc_techniciens (archive brute, jamais rejouée) ;
                     - Silver techniciens et Gold dim_technicien des ANCIENNES logic_version ;
                   puis VACUUM RETAIN 0 HOURS : les fichiers Parquet qui contenaient encore T
                   (gardés pour le time travel) sont supprimés physiquement ;
       verifier  : plus aucune valeur personnelle de T (email, matricule, ni le hash salé
                   du matricule) dans Bronze, Silver, Gold, et le time travel vers l'ancienne version échoue ;
  4. Kafka : tombstone envoyé par la procédure, puis compaction (vérifiée par le script shell).

Les valeurs personnelles à rechercher sont passées par la variable d'environnement
PII_RECHERCHE (séparées par « | ») : elles ne sont jamais écrites dans un fichier ni affichées.

Responsable : Haitam SALAH-EDDINE (avec assistant) — tâche prévue pour Rim ZAKI.
"""
from __future__ import annotations

import argparse
import hashlib
import hmac
import os
import sys
import time

from delta.tables import DeltaTable
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from common import config
from silver import pseudonymisation

BRONZE_TECH = config.table_bronze("maintenance.public.techniciens")
SILVER_TECH = config.table_silver("techniciens")
GOLD_TECH = config.table_gold("dim_technicien")


def cle_bronze(tid: int):
    """Clé Kafka Debezium (JSON) : {"technicien_id": T}."""
    return F.get_json_object("kafka_key", "$.technicien_id").cast("int") == tid


def attendre(spark: SparkSession, tid: int, delai_s: int = 300) -> None:
    """Attend que le streaming ait supprimé T de Silver et de Gold (version courante)."""
    version = config.logic_version()
    debut = time.time()
    while True:
        n_silver = spark.read.format("delta").load(SILVER_TECH) \
            .filter((F.col("technicien_id") == tid) & (F.col("logic_version") == version)).count()
        n_gold = spark.read.format("delta").load(GOLD_TECH) \
            .filter((F.col("technicien_id") == tid) & (F.col("logic_version") == version)).count()
        print(f"[oubli] v{version} : technicien {tid} encore présent : Silver {n_silver}, Gold {n_gold}")
        if n_silver == 0 and n_gold == 0:
            print("[oubli] OK : le CDC a propagé la suppression dans Silver et Gold (version courante)")
            return
        if time.time() - debut > delai_s:
            sys.exit(f"[oubli] ÉCHEC : suppression non propagée après {delai_s} s (streaming arrêté ?)")
        time.sleep(15)


def effacer(spark: SparkSession, tid: int) -> None:
    cibles = [
        # Bronze : on garde les tombstones (valeur nulle, clé seule, aucune donnée personnelle) :
        # Bronze reste ainsi une copie exacte des offsets Kafka encore présents (make verif-bronze).
        (BRONZE_TECH, cle_bronze(tid) & F.col("valeur_brute").isNotNull()),
        (SILVER_TECH, F.col("technicien_id") == tid),   # toutes les logic_version
        (GOLD_TECH, F.col("technicien_id") == tid),
    ]
    # VACUUM avec une rétention de 0 h : interdit par défaut (protège les lecteurs du time travel).
    # On le désactive pour CETTE session seulement, streaming arrêté (aucun écrivain concurrent).
    spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    for chemin, condition in cibles:
        table = DeltaTable.forPath(spark, chemin)
        avant = table.toDF().filter(condition).count()
        table.delete(condition)
        table.vacuum(0.0)
        print(f"[oubli] {chemin} : {avant} ligne(s) supprimée(s), VACUUM RETAIN 0 HOURS fait")


def verifier(spark: SparkSession, tid: int) -> None:
    valeurs = [v for v in os.environ.get("PII_RECHERCHE", "").split("|") if v]
    if not valeurs:
        sys.exit("[oubli] PII_RECHERCHE vide : rien à rechercher")
    # Forme pseudonymisée aussi : le hash salé du matricule (dernière valeur) présent en Silver/Gold
    valeurs.append(hmac.new(pseudonymisation._sel(), valeurs[-1].encode(), hashlib.sha256).hexdigest())
    erreurs = 0
    # Toutes les colonnes de chaque table, converties en texte, comparées aux valeurs personnelles
    for chemin in (BRONZE_TECH, SILVER_TECH, GOLD_TECH, config.table_bronze("maintenance.public.interventions")):
        df = spark.read.format("delta").load(chemin)
        texte = F.concat_ws("|", *[F.col(c).cast("string") for c in df.columns])
        n = df.filter(F.greatest(*[F.instr(texte, v) > 0 for v in valeurs])).count()
        print(f"[oubli] {chemin} : {n} ligne(s) contenant une valeur personnelle du technicien")
        erreurs += n
    # Time travel : la version 0 de Bronze contenait T ; ses fichiers ont été supprimés par VACUUM
    try:
        n = spark.read.format("delta").option("versionAsOf", 0).load(BRONZE_TECH).filter(cle_bronze(tid)).count()
        print(f"[oubli] ÉCHEC : le time travel (version 0) relit encore {n} ligne(s)")
        erreurs += 1
    except Exception as e:  # attendu : fichiers absents
        print(f"[oubli] OK : time travel vers la version 0 impossible ({type(e).__name__}) : fichiers supprimés")
    if erreurs:
        sys.exit("[oubli] RÉSULTAT : ÉCHEC")
    print("[oubli] RÉSULTAT : OK, aucune donnée personnelle du technicien dans le lakehouse")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("etape", choices=["attendre", "effacer", "verifier"])
    parser.add_argument("--technicien", type=int, required=True)
    args = parser.parse_args()
    spark = config.session(f"droit-oubli-{args.etape}")
    {"attendre": attendre, "effacer": effacer, "verifier": verifier}[args.etape](spark, args.technicien)
    spark.stop()


if __name__ == "__main__":
    main()
