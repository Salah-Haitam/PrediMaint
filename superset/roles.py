# =============================================================================
# Rôles Superset (exécuté par « superset shell » au démarrage, cf. docker/superset/demarrer.sh)
# Responsable : Haitam SALAH-EDDINE (avec assistant) — tâche prévue pour Chouaib IKTACHE
#
#   Admin    : créé par demarrer.sh (administration, création des graphiques)
#   Analyste : LECTURE SEULE. Il ouvre le tableau de bord « predimaint » et ses graphiques,
#              filtre et exporte, mais ne crée, ne modifie et ne supprime rien. Pas de SQL Lab
#              (pas de requête libre sur Gold) et accès limité aux 4 jeux de données Gold.
#   Utilisateur de démonstration « analyste », mot de passe lu dans SUPERSET_ANALYSTE_PASSWORD.
#
# Idempotent : relancé à chaque démarrage, il recalcule les permissions du rôle.
# =============================================================================
import os

from superset import db, security_manager as sm
from superset.connectors.sqla.models import SqlaTable

ROLE = "Analyste"
# Actions d'écriture retirées des permissions du rôle de base « Gamma »
ECRITURE = {"can_write", "can_add", "can_edit", "can_delete", "can_save", "can_import_",
            "can_export_csv_async", "muldelete", "can_copy_dash", "can_overwrite"}

role = sm.find_role(ROLE) or sm.add_role(ROLE)
gamma = sm.find_role("Gamma")
permissions = [p for p in gamma.permissions if p.permission.name not in ECRITURE]

# Accès explicite aux jeux de données Gold (la base DuckDB elle-même n'est pas ouverte : pas de SQL Lab)
for table in db.session.query(SqlaTable).all():
    if table.database and table.database.database_name.startswith("Gold PrediMaint"):
        pv = sm.find_permission_view_menu("datasource_access", table.perm)
        if pv:
            permissions.append(pv)
            print(f"[roles] {ROLE} : lecture du jeu de données {table.table_name}")

role.permissions = permissions
db.session.commit()
print(f"[roles] rôle {ROLE} : {len(permissions)} permissions (lecture seule)")

mot_de_passe = os.environ.get("SUPERSET_ANALYSTE_PASSWORD")
if mot_de_passe:
    user = sm.find_user(username="analyste")
    if user is None:
        sm.add_user("analyste", "Analyste", "PrediMaint", "analyste@predimaint.local", role,
                    password=mot_de_passe)
        print("[roles] utilisateur analyste créé")
    else:
        user.roles = [role]
        db.session.commit()
        print("[roles] utilisateur analyste : rôle vérifié")
else:
    print("[roles] SUPERSET_ANALYSTE_PASSWORD absent : utilisateur analyste non créé")

# (ligne vide ci-dessus : « superset shell » est une console interactive, elle exécute le bloc précédent)
print("[roles] terminé")
