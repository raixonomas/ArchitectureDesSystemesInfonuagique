"""Connexion à PostgreSQL via un pool de connexions.

Les paramètres viennent des variables d'environnement, définies dans
docker-compose.yml : l'image reste la même quel que soit l'environnement.
"""
import os
import time
from pathlib import Path

from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool

DATABASE_URL = os.getenv(
    "DATABASE_URL", "postgresql://banque:banque@localhost:5432/banque"
)

pool = ConnectionPool(
    DATABASE_URL,
    min_size=1,
    max_size=10,
    kwargs={"row_factory": dict_row},
    open=False,
)


def ouvrir_pool(tentatives: int = 30) -> None:
    """Ouvre le pool en attendant que la base soit prête, puis crée les tables."""
    pool.open(wait=False)
    for i in range(tentatives):
        try:
            with pool.connection() as conn:
                conn.execute("SELECT 1")
            break
        except Exception as exc:  # la base n'est pas encore prête
            print(f"Base de données indisponible ({exc}), nouvel essai {i + 1}/{tentatives}...")
            time.sleep(2)
    else:
        raise RuntimeError("Impossible de se connecter à la base de données")

    # Le schéma est embarqué dans l'image : la base n'a besoin d'aucun fichier externe
    schema = (Path(__file__).parent / "schema.sql").read_text()
    with pool.connection() as conn:
        conn.execute(schema)
