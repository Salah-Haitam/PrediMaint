"""Génère monitoring/grafana/dashboards/predimaint.json (tableau de bord Grafana provisionné).

Lancement (depuis la racine du dépôt) : python monitoring/generer_dashboard_grafana.py
Responsable : Haitam SALAH-EDDINE (avec assistant) — tâche prévue pour Chouaib IKTACHE.
"""
import json

DS = {"type": "prometheus", "uid": "prometheus"}
panels, pid = [], [0]


def nid():
    pid[0] += 1
    return pid[0]


def ligne(titre, y):
    panels.append({"type": "row", "title": titre, "id": nid(), "collapsed": False,
                   "gridPos": {"h": 1, "w": 24, "x": 0, "y": y}, "panels": []})


def serie(titre, cibles, x, y, w=12, h=8, unite="short", description=""):
    panels.append({
        "type": "timeseries", "title": titre, "id": nid(), "datasource": DS, "description": description,
        "gridPos": {"h": h, "w": w, "x": x, "y": y},
        "fieldConfig": {"defaults": {"unit": unite, "custom": {"lineWidth": 2, "fillOpacity": 10}}, "overrides": []},
        "options": {"legend": {"displayMode": "table", "placement": "bottom", "calcs": ["lastNotNull", "max"]},
                    "tooltip": {"mode": "multi"}},
        "targets": [{"datasource": DS, "expr": e, "legendFormat": l, "refId": chr(65 + i)}
                    for i, (e, l) in enumerate(cibles)]})


def stat(titre, expr, x, y, w=6, h=4, unite="short", seuils=None, description=""):
    panels.append({
        "type": "stat", "title": titre, "id": nid(), "datasource": DS, "description": description,
        "gridPos": {"h": h, "w": w, "x": x, "y": y},
        "fieldConfig": {"defaults": {"unit": unite, "thresholds": {"mode": "absolute", "steps": seuils or [
            {"color": "green", "value": None}]}}, "overrides": []},
        "options": {"reduceOptions": {"calcs": ["lastNotNull"]}, "colorMode": "background", "graphMode": "area"},
        "targets": [{"datasource": DS, "expr": expr, "refId": "A"}]})


ROUGE_SI = lambda v: [{"color": "green", "value": None}, {"color": "red", "value": v}]

# --- Ligne 1 : Kafka -----------------------------------------------------------------------
ligne("Kafka : débit des topics", 0)
serie("Débit par topic (messages/s)",
      [('sum by (topic) (rate(kafka_topic_partition_current_offset{topic=~"iot.*|maintenance.*"}[2m]))', "{{topic}}")],
      0, 1, w=16, unite="short", description="Vitesse d'arrivée des messages, calculée sur les offsets (kafka-exporter)")
stat("Messages iot.sensors.raw", 'sum(kafka_topic_partition_current_offset{topic="iot.sensors.raw"})', 16, 1, w=8)
stat("Messages iot.sensors.history", 'sum(kafka_topic_partition_current_offset{topic="iot.sensors.history"})', 16, 5, w=8)

# --- Ligne 2 : Spark Structured Streaming --------------------------------------------------
ligne("Spark streaming : retard des consommateurs et micro-batchs", 9)
serie("Retard Kafka par requête (messages non lus)",
      [("predimaint_streaming_lag_offsets", "{{requete}} ({{topics}})")], 0, 10, unite="short",
      description="maxOffsetsBehindLatest mesuré par Spark à la fin de chaque micro-batch (lag des consommateurs)")
serie("Débit traité (lignes/s)", [("predimaint_streaming_debit_traitement", "{{requete}}")], 12, 10)
serie("Durée des micro-batchs", [("predimaint_streaming_duree_lot_ms / 1000", "{{requete}}")], 0, 18, w=12, unite="s")
# Preuve de vie : dernier micro-batch OU dernier événement « idle » (requête saine sans nouvelle
# donnée, émis toutes les 10 s par Spark). Un micro-batch silver_cdc recalcule le cube Gold (≈ 2 à 3 min) :
# orange au-delà de 4 min, rouge au-delà de 10 min (requête réellement bloquée).
stat("Secondes depuis la dernière activité du streaming (max)",
     "max(time() - predimaint_streaming_actif_ts)",
     12, 18, w=6, unite="s",
     seuils=[{"color": "green", "value": None}, {"color": "orange", "value": 240}, {"color": "red", "value": 600}],
     description="Pour chaque requête : dernier micro-batch ou dernier signal « idle » (pas de nouvelle donnée). "
                 "Orange > 4 min (lot long, ex. recalcul du cube), rouge > 10 min (requête bloquée).")
stat("Executors du streaming", "predimaint_streaming_executors", 18, 18, w=6,
     seuils=[{"color": "red", "value": None}, {"color": "green", "value": 1}])
stat("Lignes lues depuis le démarrage", "sum(predimaint_streaming_lignes_total)", 12, 22, w=12)

# --- Ligne 3 : capteurs en temps réel ------------------------------------------------------
ligne("Capteurs en temps réel (simulateur IoT)", 26)
stat("Machines en dégradation", "count(predimaint_machine_etat == 1) or vector(0)", 0, 27, w=6,
     seuils=ROUGE_SI(1))
stat("Machines à l'arrêt (panne)", "count(predimaint_machine_etat == 2) or vector(0)", 6, 27, w=6,
     seuils=ROUGE_SI(1))
stat("Relevés envoyés par seconde", "sum(rate(predimaint_releves_envoyes_total[2m]))", 12, 27, w=6)
stat("Pannes simulées depuis le démarrage", "sum(predimaint_pannes_total) or vector(0)", 18, 27, w=6)
serie("Température moyenne par site (°C)",
      [('avg by (site) (predimaint_capteur_valeur{capteur="temperature_c"})', "{{site}}")], 0, 31, unite="celsius")
serie("Vibration maximale par site (mm/s)",
      [('max by (site) (predimaint_capteur_valeur{capteur="vibration_mm_s"})', "{{site}}")], 12, 31)
for i, (capteur, unite) in enumerate([("temperature_c", "celsius"), ("vibration_mm_s", "short"),
                                      ("pression_bar", "pressurebar"), ("vitesse_tr_min", "rpm")]):
    serie(f"Machine $machine : {capteur}",
          [(f'predimaint_capteur_valeur{{machine_id="$machine",capteur="{capteur}"}}', "{{machine_id}}")],
          (i % 2) * 12, 39 + (i // 2) * 7, h=7, unite=unite)

tableau = {
    "title": "PrediMaint — supervision temps réel",
    "uid": "predimaint-supervision",
    "tags": ["predimaint", "kafka", "spark"],
    "timezone": "browser", "schemaVersion": 39, "version": 1, "editable": False,
    "refresh": "15s", "time": {"from": "now-15m", "to": "now"},
    "templating": {"list": [{
        "name": "machine", "label": "Machine", "type": "query", "datasource": DS,
        "query": {"query": "label_values(predimaint_capteur_valeur, machine_id)", "refId": "machine"},
        "definition": "label_values(predimaint_capteur_valeur, machine_id)",
        "refresh": 2, "sort": 1, "current": {"text": "M-001", "value": "M-001"}}]},
    "panels": panels,
}
with open("monitoring/grafana/dashboards/predimaint.json", "w", encoding="utf-8", newline="\n") as f:
    json.dump(tableau, f, ensure_ascii=False, indent=2)
print(len(panels), "panneaux")
