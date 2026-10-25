"""API REST de l'application bancaire (FastAPI).

Documentation interactive générée automatiquement : http://localhost:8080/api/docs
"""
import socket
from contextlib import asynccontextmanager
from decimal import Decimal

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from . import banque
from .db import ouvrir_pool, pool


@asynccontextmanager
async def lifespan(app: FastAPI):
    ouvrir_pool()
    yield
    pool.close()


app = FastAPI(
    title="Banque Docker",
    description="TP2 8CLD876, question 3 : application bancaire conteneurisée",
    root_path="/api",
    lifespan=lifespan,
)


class NouveauCompte(BaseModel):
    titulaire: str = Field(min_length=1, max_length=100, examples=["Alice Tremblay"])
    depot_initial: Decimal = Field(default=Decimal("0"), ge=0, decimal_places=2)


class Montant(BaseModel):
    montant: Decimal = Field(gt=0, decimal_places=2, examples=[100])


class Virement(Montant):
    destination_id: int


def _introuvable(compte_id: int):
    return HTTPException(status_code=404, detail=f"Compte {compte_id} introuvable")


@app.get("/sante")
def sante():
    """Vérifie que l'API et la base répondent. Affiche aussi le conteneur qui a répondu."""
    with pool.connection() as conn:
        conn.execute("SELECT 1")
    return {"statut": "ok", "conteneur": socket.gethostname()}


@app.get("/comptes")
def lister_comptes():
    return banque.listerComptes()


@app.post("/comptes", status_code=201)
def creer_compte(donnees: NouveauCompte):
    return banque.creerCompte(donnees.titulaire, donnees.depot_initial)


@app.get("/comptes/{compte_id}")
def consulter_compte(compte_id: int):
    try:
        return banque.consulterCompte(compte_id)
    except banque.CompteIntrouvable:
        raise _introuvable(compte_id)


@app.delete("/comptes/{compte_id}", status_code=204)
def effacer_compte(compte_id: int):
    try:
        banque.effacerCompte(compte_id)
    except banque.CompteIntrouvable:
        raise _introuvable(compte_id)


@app.post("/comptes/{compte_id}/depot")
def deposer_argent(compte_id: int, donnees: Montant):
    try:
        return banque.deposerArgent(compte_id, donnees.montant)
    except banque.CompteIntrouvable:
        raise _introuvable(compte_id)


@app.post("/comptes/{compte_id}/retrait")
def retirer_argent(compte_id: int, donnees: Montant):
    try:
        return banque.retirerArgent(compte_id, donnees.montant)
    except banque.CompteIntrouvable:
        raise _introuvable(compte_id)
    except banque.SoldeInsuffisant as e:
        raise HTTPException(status_code=400, detail=f"Solde insuffisant (solde actuel : {e.args[0]} $)")


@app.post("/comptes/{compte_id}/virement")
def virer_argent(compte_id: int, donnees: Virement):
    try:
        return banque.virerArgent(compte_id, donnees.destination_id, donnees.montant)
    except banque.CompteIntrouvable as e:
        raise _introuvable(e.args[0])
    except banque.SoldeInsuffisant as e:
        raise HTTPException(status_code=400, detail=f"Solde insuffisant (solde actuel : {e.args[0]} $)")
    except ValueError as e:
        raise HTTPException(status_code=400, detail=str(e))
