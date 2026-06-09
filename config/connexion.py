"""
connexion.py
============
Fichier unique de connexion aux bases de données.

Fournit la fonction get_engine(db_type) qui retourne un objet SQLAlchemy Engine
selon le type de base demandé ('ods' ou 'dwh').

Les paramètres de connexion sont chargés depuis le fichier config/.env
(jamais codés en dur dans le code source).
"""

import urllib
from pathlib import Path
from sqlalchemy import create_engine
from dotenv import load_dotenv
import os

# ----------------------------------------------------------------
# Chargement du fichier .env situé dans le même dossier (config/)
# ----------------------------------------------------------------
_env_path = Path(__file__).parent / ".env"
load_dotenv(dotenv_path=_env_path)


def get_engine(db_type: str):
    """
    Crée et retourne un SQLAlchemy Engine pour la base demandée.

    Paramètres
    ----------
    db_type : str
        Type de base de données cible.
        Valeurs acceptées :
            - 'ods'  → se connecte à ODS_DATABASE (ODS_BD_Python)
            - 'dwh'  → se connecte à DWH_DATABASE (Wimbee_DW_Python)

    Retourne
    --------
    sqlalchemy.engine.Engine

    Exemple d'utilisation
    ---------------------
    from config.connexion import get_engine

    engine_ods = get_engine('ods')
    engine_dwh = get_engine('dwh')
    """

    # ------------------------------------------------------------------
    # Lecture des paramètres depuis les variables d'environnement (.env)
    # ------------------------------------------------------------------
    engine_name = os.getenv("ENGINE_NAME", "mssql+pyodbc")
    driver      = os.getenv("DRIVER",      "ODBC Driver 17 for SQL Server")
    server      = os.getenv("SERVER")

    db_type_lower = db_type.strip().lower()

    if db_type_lower == "ods":
        database = os.getenv("ODS_DATABASE")
    elif db_type_lower == "dwh":
        database = os.getenv("DWH_DATABASE")
    elif db_type_lower == "log":
        database = os.getenv("LOG_DATABASE")
    else:
        raise ValueError(
            f"[connexion.py] db_type invalide : '{db_type}'. "
            "Valeurs acceptées : 'ods', 'dwh' ou 'log'."
        )

    # Vérification que les variables obligatoires sont bien définies
    if not server:
        raise EnvironmentError(
            "[connexion.py] La variable SERVER n'est pas définie dans le fichier .env."
        )
    if not database:
        raise EnvironmentError(
            f"[connexion.py] La variable de base de données pour '{db_type}' "
            "n'est pas définie dans le fichier .env."
        )

    # ------------------------------------------------------------------
    # Construction de la chaîne de connexion ODBC et création du moteur
    # ------------------------------------------------------------------
    connection_string = (
        f"DRIVER={{{driver}}};"
        f"SERVER={server};"
        f"DATABASE={database};"
        "Trusted_Connection=yes;"
    )

    params = urllib.parse.quote_plus(connection_string)
    engine = create_engine(f"{engine_name}:///?odbc_connect={params}")

    return engine
