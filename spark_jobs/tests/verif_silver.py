"""
Test de la couche SILVER (Phase 2).

Contrôles :
  1. Conservation : pour l'historique, Silver + quarantaine = messages Kafka (rien n'est perdu).
  2. Quarantaine ≈ 0,2 % des messages, et par type de rejet proche des anomalies injectées
     par le générateur (data/historique/manifest.json).
  3. Aucun event_id en double dans Silver.
  4. RGPD : aucune colonne ni aucune valeur personnelle en clair dans Silver
     (matricule, email, nom, prénom des techniciens, relus depuis Bronze).
  5. Dimensions : une ligne Silver par clé vivante du topic CDC (hors rejets GE).

Lancement : make verif-silver      Code retour 1 si un contrôle échoue.
Responsable : Haitam SALAH-EDDINE (avec assistant) — tâche prévue pour Rim ZAKI.
"""
import json
import sys
from pathlib import Path

from pyspark.sql import functions as F

from common import config

spark = config.session("verif-silver")
v = config.logic_version()
echecs: list[str] = []


def controle(nom: str, ok: bool, detail: str) -> None:
    print(f"  [{'OK' if ok else 'ÉCHEC'}] {nom} : {detail}")
    if not ok:
        echecs.append(nom)


def delta(chemin: str):
    return spark.read.format("delta").load(chemin)


silver = delta(config.table_silver("capteurs")).filter(F.col("logic_version") == v).cache()
quar = delta(config.table_quarantaine("capteurs")).filter(F.col("logic_version") == v).cache()

# --- 1 et 2 : historique -----------------------------------------------------------
print(f"Silver capteurs (LOGIC_VERSION={v})")
nb_kafka_hist = (spark.read.format("kafka").option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP)
                 .option("subscribe", config.TOPIC_HISTORIQUE).load().count())
s_hist = silver.filter(F.col("source") == config.TOPIC_HISTORIQUE).count()
q_hist_df = quar.filter(F.col("source") == config.TOPIC_HISTORIQUE)
q_hist = q_hist_df.count()
controle("conservation historique", s_hist + q_hist == nb_kafka_hist,
         f"silver {s_hist} + quarantaine {q_hist} = {s_hist + q_hist} / kafka {nb_kafka_hist}")
taux = q_hist / max(nb_kafka_hist, 1)
# v1 : 4 types d'anomalies (≈ 0,2 %) ; v2 : les relevés à un seul capteur muet sont gardés (≈ 0,15 %)
cible = 0.002 if v < 2 else 0.0015
controle(f"taux de quarantaine ≈ {cible:.2%}", abs(taux - cible) <= 0.0003, f"{taux:.3%}")

# Rejets regroupés par type (le détail "hors_plage:temperature_c" -> "hors_plage")
par_type = {r["t"]: r["n"] for r in (
    q_hist_df.select(F.explode(F.split("raison_rejet", ";")).alias("r"))
    .select(F.split("r", ":")[0].alias("t")).groupBy("t").count().withColumnRenamed("count", "n").collect())}
manifest = Path("/data/historique/manifest.json")
if manifest.exists():
    attendu = json.loads(manifest.read_text())["anomalies_injectees"]
    if v >= 2:
        attendu["valeur_manquante"] = 0   # règle v2 : un seul capteur muet -> relevé conservé
    for typ, n_att in attendu.items():
        n = par_type.get(typ, 0)
        controle(f"rejets « {typ} »", abs(n - n_att) <= max(5, 0.02 * n_att), f"{n} (injectées : {n_att})")
else:
    print(f"  (manifest absent) rejets par type : {par_type}")

# --- 3 : doublons ------------------------------------------------------------------
nb_silver = silver.count()
nb_distincts = silver.select("event_id").distinct().count()
controle("aucun doublon d'event_id", nb_silver == nb_distincts, f"{nb_silver} lignes, {nb_distincts} event_id distincts")
live = silver.filter(F.col("source") == config.TOPIC_LIVE).count()
print(f"  (info) relevés live en Silver : {live}, quarantaine live : "
      f"{quar.filter(F.col('source') == config.TOPIC_LIVE).count()}")

# --- 4 : RGPD -----------------------------------------------------------------------
print("RGPD")
tech = delta(config.table_silver("techniciens"))
interdites = {"matricule", "email", "nom", "prenom"} & set(tech.columns)
controle("colonnes personnelles absentes", not interdites, f"colonnes : {tech.columns}")
hash_ok = tech.filter(~F.col("matricule_hash").rlike("^[0-9a-f]{64}$")).count() == 0
controle("matricule_hash = HMAC-SHA256 (64 hex)", hash_ok, f"{tech.count()} techniciens")

# Valeurs personnelles réelles, relues dans Bronze (seul spark_rw y a accès)
brut = (delta(config.table_bronze("maintenance.public.techniciens"))
        .select(F.from_json("valeur_brute", "after struct<matricule:string,nom:string,prenom:string,email:string>")
                .alias("e")).select("e.after.*").na.drop())
pii = set()
for r in brut.collect():
    pii.update(x for x in (r["matricule"], r["nom"], r["prenom"], r["email"]) if x)
trouvees = []
for table in config.TABLES_CDC + ["capteurs"]:
    df = delta(config.table_silver(table))
    textes = [f.name for f in df.schema.fields if f.dataType.simpleString() == "string"]
    if table == "capteurs":
        df = df.limit(200_000)       # les capteurs ne portent que machine_id : échantillon suffisant
    for c in textes:
        n = df.filter(F.col(c).isin(list(pii))).count()
        if n:
            trouvees.append(f"{table}.{c} ({n})")
controle("aucune valeur personnelle en clair dans Silver", not trouvees,
         f"{len(pii)} valeurs personnelles cherchées ; trouvées : {trouvees or 'aucune'}")

# --- 5 : dimensions CDC --------------------------------------------------------------
print("Dimensions (CDC)")
for table in config.TABLES_CDC:
    cle = {"machines": "machine_id", "techniciens": "technicien_id", "pieces": "piece_id",
           "interventions": "intervention_id"}[table]
    k = (spark.read.format("kafka").option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP)
         .option("subscribe", f"maintenance.public.{table}").option("failOnDataLoss", "false").load()
         .select(F.get_json_object(F.col("key").cast("string"), f"$.{cle}").alias("k"),
                 F.get_json_object(F.col("value").cast("string"), "$.op").alias("op"), "offset")
         .groupBy("k").agg(F.max_by("op", "offset").alias("op"))
         .filter(F.col("op").isNotNull() & (F.col("op") != "d")).count())
    n = delta(config.table_silver(table)).count()
    rejets = 0
    if table == "interventions":
        try:
            rejets = delta(config.table_quarantaine("interventions")).select("intervention_id").distinct().count()
        except Exception:
            rejets = 0
    # Le flux CDC continue (pannes live) : on tolère quelques lignes d'écart
    controle(f"silver.{table}", abs(n + rejets - k) <= 5, f"silver {n} + rejets {rejets} / clés vivantes Kafka {k}")

spark.stop()
print("\nRÉSULTAT :", "OK" if not echecs else f"ÉCHEC ({', '.join(echecs)})")
sys.exit(1 if echecs else 0)
