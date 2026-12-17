-- =============================================================================
-- Schéma de la base métier "maintenance" (GMAO simplifiée).
-- Exécuté par charger_maintenance.py avec le compte maintenance_app
-- (propriétaire de la base). Idempotent : IF NOT EXISTS partout.
--
-- 4 tables capturées en CDC par Debezium -> topics maintenance.public.<table>
--   machines, techniciens (DONNÉES PERSONNELLES), pieces, interventions
-- =============================================================================

-- Parc de machines (référentiel issu de data/referentiel/machines.parquet)
CREATE TABLE IF NOT EXISTS machines (
    machine_id            TEXT PRIMARY KEY,               -- M-001 ... (clé commune aux capteurs)
    type_machine          TEXT NOT NULL,
    site                  TEXT NOT NULL,
    ligne                 TEXT NOT NULL,
    date_mise_en_service  DATE NOT NULL,
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Techniciens : CONTIENT DES DONNÉES PERSONNELLES (nom, prénom, email, matricule)
-- -> pseudonymisées dès Silver, droit à l'oubli en Phase 7.
CREATE TABLE IF NOT EXISTS techniciens (
    technicien_id  INTEGER PRIMARY KEY,
    matricule      TEXT NOT NULL UNIQUE,
    nom            TEXT NOT NULL,
    prenom         TEXT NOT NULL,
    email          TEXT NOT NULL,
    site           TEXT NOT NULL,
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Catalogue des pièces détachées
CREATE TABLE IF NOT EXISTS pieces (
    piece_id       TEXT PRIMARY KEY,
    libelle        TEXT NOT NULL,
    type_panne     TEXT,                                  -- NULL = pièce de maintenance préventive
    cout_unitaire  NUMERIC(10, 2) NOT NULL,               -- en dirhams (MAD)
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Interventions correctives (après une panne) et préventives (planifiées)
CREATE TABLE IF NOT EXISTS interventions (
    intervention_id    BIGSERIAL PRIMARY KEY,
    -- Code métier unique : P-... (panne historique), PL-... (panne live), PV-... (préventive)
    -- -> garantit l'idempotence des chargements (ON CONFLICT DO NOTHING)
    code_intervention  TEXT NOT NULL UNIQUE,
    machine_id         TEXT NOT NULL REFERENCES machines (machine_id),
    -- ON DELETE SET NULL : le droit à l'oubli d'un technicien conserve l'intervention
    technicien_id      INTEGER REFERENCES techniciens (technicien_id) ON DELETE SET NULL,
    type_intervention  TEXT NOT NULL CHECK (type_intervention IN ('corrective', 'preventive')),
    type_panne         TEXT,
    date_debut         TIMESTAMPTZ NOT NULL,
    date_fin           TIMESTAMPTZ,                       -- NULL tant que l'intervention est en cours
    statut             TEXT NOT NULL CHECK (statut IN ('en_cours', 'terminee')),
    piece_id           TEXT REFERENCES pieces (piece_id),
    quantite_pieces    INTEGER NOT NULL DEFAULT 0,
    cout_main_oeuvre   NUMERIC(10, 2) NOT NULL DEFAULT 0,
    cout_pieces        NUMERIC(10, 2) NOT NULL DEFAULT 0,
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_interventions_machine ON interventions (machine_id, date_debut);

-- Registre des effacements (droit à l'oubli, RGPD art. 17) : SEULEMENT l'identifiant technique et
-- la date, aucune donnée personnelle. Les chargeurs (charger_maintenance.py, service_pannes_live.py)
-- le consultent pour ne JAMAIS recréer ni réaffecter un technicien effacé.
-- Table hors publication : elle n'est pas capturée par Debezium.
CREATE TABLE IF NOT EXISTS droits_oubli (
    technicien_id    INTEGER PRIMARY KEY,
    date_effacement  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Publication logique lue par Debezium (plugin pgoutput).
-- Créée ici par le propriétaire des tables : le compte debezium n'a besoin
-- d'aucun droit de création (publication.autocreate.mode = disabled).
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'dbz_publication') THEN
        CREATE PUBLICATION dbz_publication FOR TABLE machines, techniciens, pieces, interventions;
    END IF;
END $$;
