"""
Moteur Great Expectations exécuté DANS foreachBatch, à l'entrée de Silver.

Principe (pour un micro-batch) :
  1. on donne le DataFrame Spark du lot à Great Expectations (moteur Spark :
     les contrôles sont calculés par le cluster, pas en pandas sur le driver) ;
  2. chaque expectation est vérifiée avec result_format=COMPLETE et
     unexpected_index_column_names=[clé] : GE renvoie la CLÉ de chaque ligne fautive ;
  3. on rattache à chaque ligne fautive la liste de ses raisons de rejet
     (ex. "hors_plage:temperature_c;machine_inconnue") ;
  4. on renvoie deux DataFrames : les lignes valides (-> Silver) et les lignes
     rejetées avec leur raison (-> quarantaine).

Les règles elles-mêmes sont dans quality/suites.py.

Responsable : Haitam SALAH-EDDINE (avec assistant) — tâche prévue pour Rim ZAKI.
"""
from __future__ import annotations

import threading
from collections import Counter

import great_expectations as gx
from great_expectations.data_context.types.base import ProgressBarsConfig
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# Les requêtes streaming tournent dans des threads différents du même driver :
# le contexte GE (en mémoire) est partagé, donc protégé par un verrou.
_verrou = threading.Lock()
_contexte = None
NOM_SOURCE = "entree_silver"


def _source_ge():
    """Contexte GE éphémère (rien n'est écrit sur disque), créé une seule fois."""
    global _contexte
    if _contexte is None:
        _contexte = gx.get_context(mode="ephemeral")
        # Pas de barres de progression dans les logs du streaming
        _contexte.variables.progress_bars = ProgressBarsConfig(globally=False)
        _contexte.data_sources.add_spark(name=NOM_SOURCE)
    return _contexte.data_sources.get(NOM_SOURCE)


def _definition_lot(nom: str):
    """Un « asset » GE par table (capteurs, interventions), lot = tout le DataFrame."""
    source = _source_ge()
    try:
        asset = source.get_asset(nom)
    except LookupError:
        asset = source.add_dataframe_asset(name=nom)
    try:
        return asset.get_batch_definition("lot")
    except (KeyError, LookupError):
        return asset.add_batch_definition_whole_dataframe("lot")


def valider(df: DataFrame, regles: list[tuple[str, object]], cle: str, nom: str
            ) -> tuple[DataFrame, DataFrame, Counter]:
    """Valide df avec la suite `regles`.

    df doit avoir une colonne `cle` UNIQUE et non nulle (dédupliquer avant).
    Renvoie (valides, rejetes avec la colonne raison_rejet, compteur des rejets par règle).
    """
    for code, expectation in regles:
        expectation.meta = {"code_rejet": code}   # pour retrouver le code dans le résultat

    with _verrou:
        definition = _definition_lot(nom)        # crée le contexte GE au premier appel
        suite = gx.ExpectationSuite(name=f"suite_{nom}", expectations=[e for _, e in regles])
        lot = definition.get_batch(batch_parameters={"dataframe": df})
        resultat = lot.validate(suite, result_format={
            "result_format": "COMPLETE",
            "unexpected_index_column_names": [cle],
        })

    # (clé, code) pour chaque ligne fautive de chaque expectation en échec
    fautes: list[tuple[str, str]] = []
    compteur: Counter = Counter()
    for r in resultat.results:
        if r.success:
            continue
        code = r.expectation_config.meta["code_rejet"]
        for item in r.result.get("unexpected_index_list") or []:
            fautes.append((str(item[cle]), code))
            compteur[code] += 1

    spark = df.sparkSession
    if not fautes:
        return df, df.limit(0).withColumn("raison_rejet", F.lit(None).cast("string")), compteur

    raisons = (
        spark.createDataFrame(fautes, f"{cle}_txt string, code string")
        .groupBy(f"{cle}_txt")
        .agg(F.concat_ws(";", F.sort_array(F.collect_set("code"))).alias("raison_rejet"))
    )
    avec_cle = df.withColumn(f"{cle}_txt", F.col(cle).cast("string"))
    rejetes = avec_cle.join(raisons, f"{cle}_txt", "inner").drop(f"{cle}_txt")
    valides = avec_cle.join(raisons, f"{cle}_txt", "left_anti").drop(f"{cle}_txt")
    return valides, rejetes, compteur
