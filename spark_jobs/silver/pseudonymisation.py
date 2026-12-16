"""
Pseudonymisation RGPD des techniciens, appliquée dès l'entrée de Silver.

  - matricule -> matricule_hash = HMAC-SHA256(PII_SALT, matricule)
      * même matricule => même hash : on peut toujours compter/joindre par technicien ;
      * sans le sel (secret, uniquement dans .env), impossible de retrouver le
        matricule en essayant tous les matricules possibles (TEC-10000 à TEC-99999
        ne font que 90 000 essais : un hash SANS sel se casserait en une seconde).
  - email, nom, prenom -> supprimés (inutiles à l'analyse).

Pourquoi un HMAC calculé en Python plutôt que sha2(concat(sel, matricule)) en SQL ?
Avec F.lit(sel), le sel apparaîtrait en clair dans le plan d'exécution visible
dans l'interface Spark (onglet SQL). Ici il reste dans la fonction Python.

Responsable : Haitam SALAH-EDDINE
"""
from __future__ import annotations

import hashlib
import hmac
import os

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

# Colonnes personnelles retirées de Silver (le matricule est remplacé par son hash)
COLONNES_SUPPRIMEES = ["email", "nom", "prenom", "matricule"]


def _sel() -> bytes:
    sel = os.environ.get("PII_SALT", "")
    if len(sel) < 16 or sel.startswith("change_me"):
        raise RuntimeError("PII_SALT absent ou trop faible : générer .env avec 'make env'")
    return sel.encode()


def hacheur():
    """Fonction Spark (UDF) qui hache un matricule. Le sel est lu une fois sur le driver."""
    sel = _sel()

    def hacher(matricule: str | None) -> str | None:
        if matricule is None:
            return None
        return hmac.new(sel, matricule.encode(), hashlib.sha256).hexdigest()

    return F.udf(hacher, StringType())


def pseudonymiser_techniciens(df: DataFrame) -> DataFrame:
    return (df.withColumn("matricule_hash", hacheur()(F.col("matricule")))
              .drop(*[c for c in COLONNES_SUPPRIMEES if c in df.columns]))
