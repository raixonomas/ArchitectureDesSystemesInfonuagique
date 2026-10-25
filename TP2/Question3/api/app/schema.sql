-- Schéma de la base de données bancaire (créé par l'API à son démarrage s'il n'existe pas)

CREATE TABLE IF NOT EXISTS comptes (
    id          SERIAL PRIMARY KEY,
    titulaire   VARCHAR(100)   NOT NULL,
    solde       NUMERIC(12, 2) NOT NULL DEFAULT 0 CHECK (solde >= 0),
    cree_le     TIMESTAMPTZ    NOT NULL DEFAULT NOW()
);

-- Historique des opérations : sert à la traçabilité demandée dans l'énoncé
CREATE TABLE IF NOT EXISTS operations (
    id          SERIAL PRIMARY KEY,
    compte_id   INTEGER        NOT NULL REFERENCES comptes(id) ON DELETE CASCADE,
    type        VARCHAR(20)    NOT NULL CHECK (type IN ('OUVERTURE', 'DEPOT', 'RETRAIT', 'VIREMENT_OUT', 'VIREMENT_IN')),
    montant     NUMERIC(12, 2) NOT NULL,
    solde_apres NUMERIC(12, 2) NOT NULL,
    fait_le     TIMESTAMPTZ    NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_operations_compte ON operations(compte_id);
