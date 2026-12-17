"""
Vérifie le rôle Analyste de Superset par l'API REST (make verif-roles).
Attendu : lecture du tableau de bord et des données OK ; création, modification et SQL Lab refusés.
Responsable : Haitam SALAH-EDDINE (avec assistant) — tâche prévue pour Chouaib IKTACHE
"""
import json
import sys
import urllib.error
import urllib.request
from http.cookiejar import CookieJar
from pathlib import Path

URL = "http://127.0.0.1:8088"
ENV = dict(l.split("=", 1) for l in Path(".env").read_text(encoding="utf-8").splitlines() if "=" in l and not l.startswith("#"))
sys.stdout.reconfigure(encoding="utf-8")
ouvreur = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(CookieJar()))


def appel(methode, chemin, corps=None, jeton=None, csrf=None):
    entetes = {"Content-Type": "application/json", "Referer": URL}
    if jeton:
        entetes["Authorization"] = f"Bearer {jeton}"
    if csrf:
        entetes["X-CSRFToken"] = csrf
    req = urllib.request.Request(URL + chemin, method=methode, headers=entetes,
                                 data=json.dumps(corps).encode() if corps is not None else None)
    try:
        with ouvreur.open(req, timeout=60) as r:
            return r.status, json.loads(r.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, {}


_, r = appel("POST", "/api/v1/security/login",
             {"username": "analyste", "password": ENV["SUPERSET_ANALYSTE_PASSWORD"], "provider": "db"})
jeton = r["access_token"]
_, r = appel("GET", "/api/v1/security/csrf_token/", jeton=jeton)
csrf = r["result"]

_, ds = appel("GET", "/api/v1/dataset/?q=(page_size:100)", jeton=jeton)
id_ds = ds["result"][0]["id"] if ds.get("result") else None
tests = [
    ("lecture du tableau de bord predimaint", appel("GET", "/api/v1/dashboard/predimaint", jeton=jeton)[0], True),
    ("liste des graphiques", appel("GET", "/api/v1/chart/", jeton=jeton)[0], True),
    ("données d'un jeu de données (requête graphique)", appel("POST", "/api/v1/chart/data", {
        "datasource": {"id": id_ds, "type": "table"},
        "queries": [{"columns": [], "metrics": ["count"], "row_limit": 1}]}, jeton, csrf)[0], True),
    ("création d'un graphique", appel("POST", "/api/v1/chart/", {
        "slice_name": "test analyste", "viz_type": "table", "datasource_id": id_ds,
        "datasource_type": "table"}, jeton, csrf)[0], False),
    ("modification du tableau de bord", appel("PUT", "/api/v1/dashboard/predimaint",
                                              {"dashboard_title": "pirate"}, jeton, csrf)[0], False),
    ("SQL Lab (requête libre)", appel("POST", "/api/v1/sqllab/execute/", {
        "database_id": 1, "sql": "SELECT 1", "runAsync": False}, jeton, csrf)[0], False),
]
erreurs = 0
for nom, code, autorise in tests:
    ok = (200 <= code < 300) == autorise
    erreurs += not ok
    print(f"  {'OK ' if ok else 'KO '} {nom:50s} HTTP {code} ({'attendu : autorisé' if autorise else 'attendu : refusé'})")
print(f"jeux de données visibles : {len(ds.get('result', []))}")
print("RÉSULTAT : OK, rôle Analyste en lecture seule" if not erreurs else f"RÉSULTAT : {erreurs} écart(s)")
sys.exit(1 if erreurs else 0)
