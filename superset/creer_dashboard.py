"""
Construit le tableau de bord Superset « PrediMaint — maintenance prédictive » par l'API REST.

À lancer UNE fois dans le conteneur Superset (make superset-dashboard), puis exporter le résultat
dans superset/dashboard_predimaint.zip (make superset-export) : c'est ce ZIP versionné qui est
importé automatiquement au démarrage de Superset (docker/superset/demarrer.sh).
Le script est idempotent : il remplace les objets qui portent déjà le même nom.

Contenu :
  - connexion « Gold PrediMaint (DuckDB) » : duckdb:///:memory:, identifiants bi_ro lus dans
    l'environnement (superset_config.py), donc JAMAIS stockés dans Superset ni dans l'export ;
  - jeux de données virtuels (SQL) sur les tables Delta de Gold, filtrés sur la DERNIÈRE
    logic_version (un rejeu Kappa est donc pris en compte sans rien modifier) ;
  - graphiques : KPI globaux, pannes par site / ligne / type / mois, machines à risque,
    top 10 des machines par risque avec le seuil d'alerte (démo de la panne en direct) ;
  - rafraîchissement automatique toutes les 60 s, cache de 30 s sur les prédictions.

Responsable : Haitam SALAH-EDDINE (avec assistant) — tâche prévue pour Rim ZAKI.
"""
from __future__ import annotations

import json
import os

import requests

URL = "http://localhost:8088"
NOM_BASE = "Gold PrediMaint (DuckDB)"
TITRE = "PrediMaint — maintenance prédictive"
SLUG = "predimaint"


def gold(table: str) -> str:
    return f"delta_scan('s3://gold/{table}')"


def derniere_version(table: str) -> str:
    return f"logic_version = (SELECT max(logic_version) FROM {gold(table)})"


JEUX = {
    "kpi_rollup": f"SELECT * FROM {gold('kpi_rollup')} WHERE {derniere_version('kpi_rollup')}",
    "kpi_machine": f"SELECT * FROM {gold('kpi_machine')} WHERE {derniere_version('kpi_machine')}",
    # Grain le plus fin du CUBE (site x type de machine x type de panne x mois)
    "pannes_detail": (f"SELECT site, type_machine, type_panne, mois, nb_pannes, mttr_h, heures_arret, cout_total "
                      f"FROM {gold('cube_pannes')} WHERE niveau_agregation = 0 AND {derniere_version('cube_pannes')}"),
    # Dernière prédiction de chaque machine, avec le modèle le plus récent
    "predictions_recentes": (
        f"SELECT machine_id, site, ligne, type_machine, CAST(heure AS TIMESTAMP) AS heure, "
        f"round(probabilite_panne_24h, 4) AS probabilite_panne_24h, alerte, seuil, modele_version, modele_algorithme "
        f"FROM {gold('predictions')} "
        f"WHERE modele_version = (SELECT max(modele_version) FROM {gold('predictions')}) "
        f"QUALIFY row_number() OVER (PARTITION BY machine_id ORDER BY heure DESC) = 1"),
}
# Top 10 des machines par risque : libellé préfixé par le rang (« 01. M-042 ») pour que l'axe des
# abscisses reste trié par risque décroissant ; le seuil vient de la table (seuil du modèle champion)
JEUX["risque_top10"] = (
    "SELECT lpad(CAST(rang AS VARCHAR), 2, '0') || '. ' || machine_id AS machine, machine_id, site, "
    "probabilite_panne_24h, seuil, alerte, heure "
    f"FROM (SELECT *, row_number() OVER (ORDER BY probabilite_panne_24h DESC, machine_id) AS rang "
    f"FROM ({JEUX['predictions_recentes']})) WHERE rang <= 10")
# Jeux de données des prédictions : cache court (30 s), pour voir une alerte pendant la démonstration
CACHE_COURT = {"predictions_recentes": 30, "risque_top10": 30}


def metrique(sql: str, label: str) -> dict:
    return {"expressionType": "SQL", "sqlExpression": sql, "label": label}


def filtre(sql: str) -> dict:
    return {"expressionType": "SQL", "sqlExpression": sql, "clause": "WHERE"}


class Api:
    def __init__(self):
        self.s = requests.Session()
        jeton = self.s.post(f"{URL}/api/v1/security/login", json={
            "username": "admin", "password": os.environ["SUPERSET_ADMIN_PASSWORD"],
            "provider": "db", "refresh": True}).json()["access_token"]
        self.s.headers["Authorization"] = f"Bearer {jeton}"
        self.s.headers["X-CSRFToken"] = self.s.get(f"{URL}/api/v1/security/csrf_token/").json()["result"]
        self.s.headers["Referer"] = URL

    def appel(self, methode: str, chemin: str, **kw) -> dict:
        r = self.s.request(methode, f"{URL}/api/v1/{chemin}", **kw)
        if r.status_code >= 400:
            raise RuntimeError(f"{methode} {chemin} -> {r.status_code} {r.text[:400]}")
        return r.json() if r.text else {}

    def chercher(self, ressource: str, colonne: str, valeur: str) -> list[int]:
        q = json.dumps({"filters": [{"col": colonne, "opr": "eq", "value": valeur}], "page_size": 100})
        return [o["id"] for o in self.appel("GET", f"{ressource}/", params={"q": q})["result"]]


def main() -> None:
    api = Api()

    # 1. Connexion DuckDB (sans aucun secret)
    ids = api.chercher("database", "database_name", NOM_BASE)
    base = {"database_name": NOM_BASE, "sqlalchemy_uri": "duckdb:///:memory:", "expose_in_sqllab": True,
            "allow_ctas": False, "allow_cvas": False, "allow_dml": False}
    id_base = ids[0] if ids else api.appel("POST", "database/", json=base)["id"]

    # 2. Ménage : graphiques et tableau de bord existants du même nom
    for i in api.chercher("dashboard", "slug", SLUG):
        api.appel("DELETE", f"dashboard/{i}")

    # 3. Jeux de données virtuels
    jeux = {}
    for nom, sql in JEUX.items():
        for i in api.chercher("dataset", "table_name", nom):
            for c in api.chercher("chart", "datasource_id", str(i)):
                api.appel("DELETE", f"chart/{c}")
            api.appel("DELETE", f"dataset/{i}")
        jeux[nom] = api.appel("POST", "dataset/", json={
            "database": id_base, "table_name": nom, "sql": sql, "schema": "main"})["id"]
        api.appel("PUT", f"dataset/{jeux[nom]}/refresh")
        if nom in CACHE_COURT:
            api.appel("PUT", f"dataset/{jeux[nom]}", json={"cache_timeout": CACHE_COURT[nom]})
        print(f"jeu de données {nom} : id {jeux[nom]}")

    # 4. Graphiques
    def graphique(nom, viz, jeu, **params):
        params.update({"viz_type": viz, "datasource": f"{jeux[jeu]}__table"})
        params.setdefault("adhoc_filters", [])
        return api.appel("POST", "chart/", json={
            "slice_name": nom, "viz_type": viz, "datasource_id": jeux[jeu], "datasource_type": "table",
            "params": json.dumps(params)})["id"]

    total = [filtre("niveau = 'total'")]
    g = {
        "pannes": graphique("Pannes (total)", "big_number_total", "kpi_rollup", adhoc_filters=total,
                            metric=metrique("SUM(nb_pannes)", "Pannes"), y_axis_format=",d"),
        "mttr": graphique("MTTR (heures)", "big_number_total", "kpi_rollup", adhoc_filters=total,
                          metric=metrique("MAX(mttr_h)", "MTTR (h)"), y_axis_format=",.2f"),
        "mtbf": graphique("MTBF (heures)", "big_number_total", "kpi_rollup", adhoc_filters=total,
                          metric=metrique("MAX(mtbf_h)", "MTBF (h)"), y_axis_format=",.0f"),
        "dispo": graphique("Disponibilité", "big_number_total", "kpi_rollup", adhoc_filters=total,
                           metric=metrique("MAX(disponibilite)", "Disponibilité"), y_axis_format=".2%"),
        "alertes": graphique("Machines en alerte (panne < 24 h)", "big_number_total", "predictions_recentes",
                             metric=metrique("SUM(CASE WHEN alerte = 'oui' THEN 1 ELSE 0 END)", "Alertes"),
                             y_axis_format=",d"),
        "site": graphique("Pannes et disponibilité par site", "table", "kpi_rollup",
                          adhoc_filters=[filtre("niveau = 'site'")], query_mode="raw",
                          all_columns=["site", "nb_machines", "nb_pannes", "mttr_h", "mtbf_h", "disponibilite",
                                       "cout_total"],
                          order_by_cols=[json.dumps(["nb_pannes", False])], row_limit=10),
        "ligne": graphique("Pannes par site et type de machine", "echarts_timeseries_bar", "pannes_detail",
                           x_axis="site", groupby=["type_machine"], metrics=[metrique("SUM(nb_pannes)", "Pannes")],
                           stack="Stack", show_legend=True, rich_tooltip=True, row_limit=1000,
                           x_axis_title="Site", y_axis_title="Pannes"),
        "type": graphique("Répartition des pannes par type", "pie", "pannes_detail", groupby=["type_panne"],
                          metric=metrique("SUM(nb_pannes)", "Pannes"), show_labels=True,
                          label_type="key_percent", show_legend=True, row_limit=100),
        "mois": graphique("Pannes par mois et par site", "echarts_timeseries_bar", "pannes_detail",
                          x_axis="mois", groupby=["site"], metrics=[metrique("SUM(nb_pannes)", "Pannes")],
                          stack="Stack", show_legend=True, rich_tooltip=True, row_limit=10000,
                          x_axis_sort_asc=True),
        # Barres = probabilité actuelle (dernière heure scorée), ligne = seuil d'alerte du champion
        "top10": graphique("Top 10 des machines par risque (probabilité de panne < 24 h et seuil d'alerte)",
                           "mixed_timeseries", "risque_top10",
                           x_axis="machine", time_grain_sqla=None,
                           metrics=[metrique("MAX(probabilite_panne_24h)", "Probabilité de panne < 24 h")],
                           metrics_b=[metrique("MAX(seuil)", "Seuil d'alerte (modèle champion)")],
                           groupby=[], groupby_b=[], adhoc_filters_b=[], row_limit=10, row_limit_b=10,
                           seriesType="bar", seriesTypeB="line", showValue=True, showValueB=False,
                           markerEnabledB=True, show_legend=True, legendOrientation="top",
                           y_axis_format=".0%", y_axis_bounds=[0, 1], yAxisIndex=0, yAxisIndexB=0,
                           x_axis_title="", xAxisLabelRotation=45, truncateYAxis=True, rich_tooltip=True,
                           color_scheme="supersetColors"),
        "risque": graphique("Machines à risque (dernière prédiction)", "table", "predictions_recentes",
                            query_mode="raw",
                            all_columns=["machine_id", "site", "ligne", "type_machine", "probabilite_panne_24h",
                                         "alerte", "heure", "modele_version"],
                            order_by_cols=[json.dumps(["probabilite_panne_24h", False])], row_limit=15),
        "machines": graphique("Machines les plus en panne", "table", "kpi_machine", query_mode="raw",
                              all_columns=["machine_id", "site", "ligne", "type_machine", "nb_pannes", "mttr_h",
                                           "mtbf_h", "disponibilite", "cout_total"],
                              order_by_cols=[json.dumps(["nb_pannes", False])], row_limit=15),
    }

    # 5. Mise en page : lignes de graphiques (largeur totale 12)
    lignes = [[("pannes", 2), ("mttr", 2), ("mtbf", 3), ("dispo", 2), ("alertes", 3)],
              [("top10", 6), ("risque", 6)],
              [("site", 6), ("ligne", 6)],
              [("mois", 8), ("type", 4)],
              [("machines", 12)]]
    # uuid + nom de chaque graphique : à l'import du ZIP (démarrage de Superset), les graphiques sont
    # rattachés à la mise en page PAR UUID ; sans uuid, Superset les croit absents et les ajoute tous
    # dans une ligne supplémentaire (graphiques en double, sans titre dans la grille).
    infos = {c["id"]: c for c in api.appel(
        "GET", "chart/?q=(columns:!(id,uuid,slice_name),page_size:100)")["result"]}
    pos = {"DASHBOARD_VERSION_KEY": "v2",
           "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
           "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": TITRE}},
           "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]}}
    for n, ligne in enumerate(lignes, 1):
        rid = f"ROW-{n}"
        pos["GRID_ID"]["children"].append(rid)
        pos[rid] = {"type": "ROW", "id": rid, "children": [], "parents": ["ROOT_ID", "GRID_ID"],
                    "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        for cle, largeur in ligne:
            cid = f"CHART-{cle}"
            pos[rid]["children"].append(cid)
            pos[cid] = {"type": "CHART", "id": cid, "children": [], "parents": ["ROOT_ID", "GRID_ID", rid],
                        "meta": {"chartId": g[cle], "uuid": infos[g[cle]]["uuid"],
                                 "sliceName": infos[g[cle]]["slice_name"],
                                 "width": largeur, "height": 26 if n == 1 else 60}}
    tableau = api.appel("POST", "dashboard/", json={
        "dashboard_title": TITRE, "slug": SLUG, "published": True,
        "position_json": json.dumps(pos),
        "json_metadata": json.dumps({"refresh_frequency": 60, "color_scheme": "supersetColors"})})["id"]
    for c in g.values():
        api.appel("PUT", f"chart/{c}", json={"dashboards": [tableau]})
    print(f"tableau de bord « {TITRE} » : id {tableau}, {len(g)} graphiques -> {URL}/superset/dashboard/{SLUG}/")


if __name__ == "__main__":
    main()
