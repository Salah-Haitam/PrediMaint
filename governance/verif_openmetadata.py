"""
Vérifie le catalogue OpenMetadata par l'API REST (make verif-governance).
Responsable : Haitam SALAH-EDDINE (avec assistant).
"""
import base64
import os
import sys

import requests

OM = os.environ.get("OM_URL", "http://openmetadata-server:8585/api")
s = requests.Session()
r = s.post(f"{OM}/v1/users/login", json={"email": os.environ.get("OM_ADMIN_EMAIL", "admin@predimaint.local"),
           "password": base64.b64encode(os.environ["OPENMETADATA_ADMIN_PASSWORD"].encode()).decode()})
s.headers["Authorization"] = f"Bearer {r.json()['accessToken']}"
LAKE = "lakehouse_predimaint.default"
erreurs = 0


def controle(nom, ok, detail):
    global erreurs
    erreurs += not ok
    print(f"  [{'OK' if ok else 'ÉCHEC'}] {nom} : {detail}")


def get(chemin):
    return s.get(OM + chemin, timeout=60).json()


# 1. Tables par schéma (connecteur Delta Lake natif) et base source (PostgreSQL)
attendu = {"bronze": 6, "silver": 5, "gold": 11, "quarantine": 1}
for schema, n in attendu.items():
    tables = get(f"/v1/tables?databaseSchema={LAKE}.{schema}&limit=100")["data"]
    controle(f"tables Delta {schema}", len(tables) == n, f"{len(tables)} / {n} attendues")
pg = get("/v1/tables?databaseSchema=maintenance_postgres.maintenance.public&limit=100")["data"]
controle("tables PostgreSQL maintenance", len(pg) >= 5, f"{sorted(t['name'] for t in pg)}")

# 2. Colonnes lues depuis le _delta_log (sans lire les données)
t = get(f"/v1/tables/name/{LAKE}.silver.capteurs?fields=columns")
controle("colonnes de silver.capteurs", len(t["columns"]) >= 8, f"{len(t['columns'])} colonnes")

# 3. Tags PII
t = get("/v1/tables/name/maintenance_postgres.maintenance.public.techniciens?fields=columns,tags")
pii = sorted(c["name"] for c in t["columns"] if any(x["tagFQN"] == "PII.Sensitive" for x in c.get("tags", [])))
controle("PII.Sensitive sur la source techniciens", pii == ["email", "matricule", "nom", "prenom"], pii)

# 4. Glossaire relié aux KPI
id_glossaire = get("/v1/glossaries/name/PrediMaint")["id"]
termes = [x["name"] for x in get(f"/v1/glossaryTerms?glossary={id_glossaire}&limit=50")["data"]]
controle("glossaire PrediMaint", {"MTBF", "MTTR", "Disponibilite"} <= set(termes), termes)
t = get(f"/v1/tables/name/{LAKE}.gold.kpi_machine?fields=columns,tags")
lies = {c["name"]: [x["tagFQN"] for x in c.get("tags", [])] for c in t["columns"] if c.get("tags")}
controle("terme MTBF sur gold.kpi_machine.mtbf_h", "PrediMaint.MTBF" in lies.get("mtbf_h", []), lies)

# 5. Description et propriétaire
t = get(f"/v1/tables/name/{LAKE}.bronze.cdc_techniciens?fields=owners")
controle("description + propriétaire de bronze.cdc_techniciens", bool(t.get("description")) and bool(t.get("owners")),
         [o["name"] for o in t.get("owners", [])])

# 6. Lignage complet source -> Bronze -> Silver -> Gold
lg = get(f"/v1/lineage/table/name/{LAKE}.silver.techniciens?upstreamDepth=3&downstreamDepth=3")
noms = {n["fullyQualifiedName"].split(".")[-2] + "." + n["name"] for n in lg.get("nodes", [])}
controle("lignage de silver.techniciens", {"public.techniciens", "bronze.cdc_techniciens", "gold.dim_technicien"} <= noms,
         sorted(noms))

print("RÉSULTAT :", "OK" if erreurs == 0 else f"{erreurs} échec(s)")
sys.exit(1 if erreurs else 0)
