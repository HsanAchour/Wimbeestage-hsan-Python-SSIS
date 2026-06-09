"""
load_dimensions.py
==================
Chargement des tables de dimensions dans le DWH (SCD Type 1).

Pour chaque dimension définie dans DIMENSIONS, le processus exécute
5 étapes via les fonctions de fonctionnalites.py :

    Étape 1 : Extraction ODS
    Étape 2 : Extraction DWH existant
    Étape 3 : Détection des nouveaux enregistrements
    Étape 4 : Insertion des nouveaux
    Étape 5 : Mise à jour SCD Type 1

Ajouter une dimension = ajouter un dict dans DIMENSIONS, rien d'autre.
"""

import sys
import time
from pathlib import Path
from sqlalchemy import text

sys.path.insert(0, str(Path(__file__).parent.parent.resolve()))
from config.connexion import get_engine

from scripts.fonctionnalites import (
    etape1_extraire_ods,
    etape2_extraire_dwh,
    etape3_detecter_nouveaux,
    etape4_inserer_nouveaux,
    etape5_mettre_a_jour,
    log_demarrer_transaction,
    log_terminer_transaction,
    log_enregistrer_details,
    log_enregistrer_erreur,
)

NOM_PACKAGE = "load_dimensions.py"

# Création des moteurs via le fichier unique de connexion
engine_ods = get_engine('ods')
engine_dwh = get_engine('dwh')
engine_log = get_engine('log')


# ===========================================================================
# REGISTRE DES DIMENSIONS
# ===========================================================================

DIMENSIONS = [
    {
        "table_ods"     : "ODS_clients",
        "table_dwh"     : "DWH_Dim_clients",
        "cle"           : "client_code",
        "colonnes"      : ["client_code", "client_name"],
        "colonnes_vides": ["client_code", "client_name"],
        "colonnes_maj"  : {"client_name": None},
    },
    {
        "table_ods"     : "ODS_categories",
        "table_dwh"     : "DWH_Dim_categories",
        "cle"           : "category_code",
        "colonnes"      : ["category_code", "category_name"],
        "colonnes_vides": ["category_code", "category_name"],
        "colonnes_maj"  : {"category_name": None},
    },
    {
        "table_ods"     : "ODS_products",
        "table_dwh"     : "DWH_Dim_products",
        "cle"           : "product_code",
        "colonnes"      : ["product_code", "product_name", "category_code"],
        "colonnes_vides": ["product_code", "product_name", "category_code"],
        "colonnes_maj"  : {"product_name": None, "category_code": None},
    },
    {
        "table_ods"     : "ODS_regions",
        "table_dwh"     : "DWH_Dim_regions",
        "cle"           : "region_code",
        "colonnes"      : ["region_code", "region_name"],
        "colonnes_vides": ["region_code", "region_name"],
        "colonnes_maj"  : {"region_name": None},
    },
    {
        "table_ods"     : "ODS_salespersons",
        "table_dwh"     : "DWH_Dim_salespersons",
        "cle"           : "salesperson_code",
        "colonnes"      : ["salesperson_code", "salesperson_name", "email"],
        "colonnes_vides": ["salesperson_code", "salesperson_name", "email"],
        "colonnes_maj"  : {"salesperson_name": None, "email": None},
    },
]


# ===========================================================================
# BOUCLE PRINCIPALE
# ===========================================================================

def charger_toutes_les_dimensions():
    print("=== [DWH] Début du chargement de toutes les dimensions ===\n")

    total_traitees = 0
    total_rejetees = 0
    debut_global   = time.time()

    with engine_log.connect() as conn_log:
        log_id = log_demarrer_transaction(conn_log, NOM_PACKAGE)

        try:
            with engine_ods.connect() as conn_ods, engine_dwh.connect() as conn_dwh:
                for dim in DIMENSIONS:
                    print(f"--- [DWH] Chargement de {dim['table_dwh']} ---")
                    try:
                        df_ods = etape1_extraire_ods(conn_ods, dim["table_ods"])
                        if df_ods is None:
                            log_enregistrer_erreur(
                                conn_log, log_id,
                                f"Table ODS vide : {dim['table_ods']}",
                                dim["table_ods"]
                            )
                            total_rejetees += 1
                            continue

                        nb_source = len(df_ods)

                        df_dim      = etape2_extraire_dwh(conn_dwh, dim["table_dwh"], dim["colonnes_vides"])
                        df_nouveaux = etape3_detecter_nouveaux(df_ods, df_dim, dim["cle"])

                        etape4_inserer_nouveaux(df_nouveaux, dim["colonnes"], dim["table_dwh"], engine_dwh)
                        etape5_mettre_a_jour(df_ods, df_dim, dim["cle"], dim["colonnes_maj"], dim["table_dwh"], conn_dwh)

                        total_traitees += nb_source

                    except Exception as e:
                        msg = f"Erreur sur dimension {dim['table_dwh']} : {e}"
                        print(f"  [ERREUR] {msg}")
                        log_enregistrer_erreur(conn_log, log_id, str(e), dim["table_dwh"])
                        total_rejetees += 1

            duree = time.time() - debut_global
            log_enregistrer_details(conn_log, log_id, total_traitees, total_rejetees, duree)
            statut_final = "ECHEC" if total_rejetees > 0 and total_traitees == 0 else "SUCCES"
            log_terminer_transaction(conn_log, log_id, statut_final)

        except Exception as e:
            duree = time.time() - debut_global
            log_enregistrer_erreur(conn_log, log_id, str(e))
            log_enregistrer_details(conn_log, log_id, total_traitees, total_rejetees, duree)
            log_terminer_transaction(conn_log, log_id, "ECHEC")
            raise

    print("=== [DWH] Fin du chargement des dimensions ===")


# ===========================================================================
# DIMENSION DATE — cas particulier : procédure stockée SQL Server
# ===========================================================================

def charger_dim_dates():
    print("--- [DWH] Début du chargement de Dim_Dates via Procédure Stockée ---")
    with engine_dwh.connect() as conn_dwh:
        try:
            nom_procedure = "dbo.sp_Populate_Dim_Date"
            print(f"  Exécution de la procédure stockée : {nom_procedure}...")
            conn_dwh.execute(text(f"EXEC {nom_procedure}'2024-01-01', '2026-12-31'"))
            conn_dwh.commit()
            print("  [SUCCESS] La dimension date a été mise à jour par SQL Server.")
        except Exception as e:
            print(f"  ERREUR lors de l'exécution de la procédure stockée : {e}")


# ===========================================================================
# POINT D'ENTRÉE
# ===========================================================================

if __name__ == "__main__":
    charger_toutes_les_dimensions()
    charger_dim_dates()
