"""Logique métier de l'application bancaire.

Chaque fonction ouvre une transaction : soit toutes les écritures réussissent,
soit aucune n'est appliquée. Les retraits et virements verrouillent la ligne
du compte (SELECT ... FOR UPDATE) pour éviter deux retraits simultanés qui
rendraient le solde négatif.
"""
from decimal import Decimal

from .db import pool


class CompteIntrouvable(Exception):
    pass


class SoldeInsuffisant(Exception):
    pass


def _journaliser(conn, compte_id: int, type_op: str, montant: Decimal, solde_apres: Decimal) -> None:
    conn.execute(
        "INSERT INTO operations (compte_id, type, montant, solde_apres) VALUES (%s, %s, %s, %s)",
        (compte_id, type_op, montant, solde_apres),
    )


def _verrouiller_compte(conn, compte_id: int) -> dict:
    compte = conn.execute(
        "SELECT * FROM comptes WHERE id = %s FOR UPDATE", (compte_id,)
    ).fetchone()
    if compte is None:
        raise CompteIntrouvable(compte_id)
    return compte


def creerCompte(titulaire: str, depot_initial: Decimal = Decimal("0")) -> dict:
    with pool.connection() as conn, conn.transaction():
        compte = conn.execute(
            "INSERT INTO comptes (titulaire, solde) VALUES (%s, %s) RETURNING *",
            (titulaire, depot_initial),
        ).fetchone()
        _journaliser(conn, compte["id"], "OUVERTURE", depot_initial, depot_initial)
        return compte


def effacerCompte(compte_id: int) -> None:
    with pool.connection() as conn, conn.transaction():
        supprime = conn.execute(
            "DELETE FROM comptes WHERE id = %s RETURNING id", (compte_id,)
        ).fetchone()
        if supprime is None:
            raise CompteIntrouvable(compte_id)


def deposerArgent(compte_id: int, montant: Decimal) -> dict:
    with pool.connection() as conn, conn.transaction():
        compte = _verrouiller_compte(conn, compte_id)
        nouveau_solde = compte["solde"] + montant
        compte = conn.execute(
            "UPDATE comptes SET solde = %s WHERE id = %s RETURNING *",
            (nouveau_solde, compte_id),
        ).fetchone()
        _journaliser(conn, compte_id, "DEPOT", montant, nouveau_solde)
        return compte


def retirerArgent(compte_id: int, montant: Decimal) -> dict:
    with pool.connection() as conn, conn.transaction():
        compte = _verrouiller_compte(conn, compte_id)
        if compte["solde"] < montant:
            raise SoldeInsuffisant(compte["solde"])
        nouveau_solde = compte["solde"] - montant
        compte = conn.execute(
            "UPDATE comptes SET solde = %s WHERE id = %s RETURNING *",
            (nouveau_solde, compte_id),
        ).fetchone()
        _journaliser(conn, compte_id, "RETRAIT", montant, nouveau_solde)
        return compte


def consulterCompte(compte_id: int) -> dict:
    with pool.connection() as conn:
        compte = conn.execute(
            "SELECT * FROM comptes WHERE id = %s", (compte_id,)
        ).fetchone()
        if compte is None:
            raise CompteIntrouvable(compte_id)
        compte["operations"] = conn.execute(
            "SELECT type, montant, solde_apres, fait_le FROM operations "
            "WHERE compte_id = %s ORDER BY id DESC",
            (compte_id,),
        ).fetchall()
        return compte


# --- Fonctions supplémentaires (permises par l'énoncé) ---

def listerComptes() -> list[dict]:
    with pool.connection() as conn:
        return conn.execute("SELECT * FROM comptes ORDER BY id").fetchall()


def virerArgent(source_id: int, destination_id: int, montant: Decimal) -> dict:
    if source_id == destination_id:
        raise ValueError("Les comptes source et destination doivent être différents")
    with pool.connection() as conn, conn.transaction():
        # Verrouillage dans un ordre fixe pour éviter les interblocages
        premier, second = sorted((source_id, destination_id))
        comptes = {premier: _verrouiller_compte(conn, premier), second: _verrouiller_compte(conn, second)}
        source, destination = comptes[source_id], comptes[destination_id]
        if source["solde"] < montant:
            raise SoldeInsuffisant(source["solde"])
        solde_source = source["solde"] - montant
        solde_dest = destination["solde"] + montant
        conn.execute("UPDATE comptes SET solde = %s WHERE id = %s", (solde_source, source_id))
        conn.execute("UPDATE comptes SET solde = %s WHERE id = %s", (solde_dest, destination_id))
        _journaliser(conn, source_id, "VIREMENT_OUT", montant, solde_source)
        _journaliser(conn, destination_id, "VIREMENT_IN", montant, solde_dest)
        return {"source": source_id, "destination": destination_id, "montant": montant,
                "solde_source": solde_source, "solde_destination": solde_dest}
