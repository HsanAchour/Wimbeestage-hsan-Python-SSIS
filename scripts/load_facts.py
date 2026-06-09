"""
load_facts.py
=============
Chargement des tables de faits dans le DWH.

Pour chaque entrée de FAITS, le processus exécute 7 étapes via
les fonctions de fonctionnalites.py :

    Étape 1 : Extraction ODS + normalisation date
    Étape 2 : Chargement des dimensions (Lookups)
    Étape 3 : Résolution des clés surrogate
    Étape 4 : Filtrage des orphelins
    Étape 5 : Préparation des colonnes finales + types
    Étape 6 : Déduplication NOT EXISTS SQL
    Étape 7 : Insertion + commit

Ajouter une table de faits = ajouter un dict dans FAITS, rien d'autre.
"""

import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent.parent.resolve()))
from config.connexion import get_engine

from scripts.fonctionnalites import (
    etape1_extraire_ods_fait,
    etape2_charger_dimensions_lookup,
    etape3_resoudre_cles_surrogate,
    etape4_filtrer_orphelins,
    etape5_preparer_colonnes_finales,
    etape6_filtrer_doublons,
    etape7_inserer_faits,
    log_demarrer_transaction,
    log_terminer_transaction,
    log_enregistrer_details,
    log_enregistrer_erreur,
)

NOM_PACKAGE = "load_facts.py"

# Création des moteurs via le fichier unique de connexion
engine_ods = get_engine('ods')
engine_dwh = get_engine('dwh')
engine_log = get_engine('log')


# ===========================================================================
# REGISTRE DES TABLES DE FAITS
# ===========================================================================

FAITS = [
    # ------------------------------------------------------------------
    # FACT SALES
    # ------------------------------------------------------------------
    {
        "table_ods" : "ODS_sales",
        "table_dwh" : "DWH_Fact_sales",
        "col_date"  : "date",

        "lookups": [
            {"connexion": "dwh", "table": "dbo.DWH_Dim_clients",
             "select": "client_key, client_code",           "alias": "df_clients"},
            {"connexion": "dwh", "table": "dbo.DWH_Dim_products",
             "select": "product_key, product_code",         "alias": "df_products"},
            {"connexion": "ods", "table": "dbo.ODS_products",
             "select": "product_code, unit_price",          "alias": "df_products_ods"},
            {"connexion": "dwh", "table": "dbo.DWH_Dim_salespersons",
             "select": "salesperson_key, salesperson_code", "alias": "df_salespersons"},
            {"connexion": "dwh", "table": "dbo.DWH_Dim_Date",
             "select": "date_id, date_complete",            "alias": "df_dates",
             "col_date": "date_complete"},
        ],

        "jointures_config": [
            {"alias": "df_clients",      "left_on": "client_code",      "right_on": "client_code"},
            {"alias": "df_products",     "left_on": "product_code",     "right_on": "product_code"},
            {"alias": "df_products_ods", "left_on": "product_code",     "right_on": "product_code"},
            {"alias": "df_salespersons", "left_on": "salesperson_code", "right_on": "salesperson_code"},
            {"alias": "df_dates",        "left_on": "date",             "right_on": "date_complete"},
        ],

        "cles_surrogate"   : ["client_key", "product_key", "salesperson_key", "date_id"],

        "colonnes_et_types": {
            "client_key"     : int,
            "product_key"    : int,
            "salesperson_key": int,
            "quantity"       : int,
            "total_amount"   : float,
            "date_id"        : int,
            "unit_price"     : float,
        },

        "cles_dedup": ["client_key", "product_key", "salesperson_key", "date_id"],
        "col_tri"   : "date_id",
    },

    # ------------------------------------------------------------------
    # FACT STOCK
    # ------------------------------------------------------------------
    {
        "table_ods" : "ODS_stock",
        "table_dwh" : "DWH_Fact_stock",
        "col_date"  : "date",

        "lookups": [
            {"connexion": "dwh", "table": "dbo.DWH_Dim_products",
             "select": "product_key, product_code", "alias": "df_products"},
            {"connexion": "dwh", "table": "dbo.DWH_Dim_regions",
             "select": "region_key, region_code",   "alias": "df_regions"},
            {"connexion": "dwh", "table": "dbo.DWH_Dim_Date",
             "select": "date_id, date_complete",    "alias": "df_dates",
             "col_date": "date_complete"},
        ],

        "jointures_config": [
            {"alias": "df_products", "left_on": "product_code", "right_on": "product_code"},
            {"alias": "df_regions",  "left_on": "region_code",  "right_on": "region_code"},
            {"alias": "df_dates",    "left_on": "date",         "right_on": "date_complete"},
        ],

        "cles_surrogate"   : ["product_key", "region_key", "date_id"],

        "colonnes_et_types": {
            "product_key"   : int,
            "region_key"    : int,
            "stock_quantity": int,
            "date_id"       : int,
        },

        "cles_dedup": ["product_key", "region_key", "date_id"],
        "col_tri"   : "date_id",
    },
]


# ===========================================================================
# BOUCLE PRINCIPALE
# ===========================================================================

def charger_tous_les_faits():
    print("=== [DWH] Début du chargement de toutes les tables de faits ===\n")

    total_traitees = 0
    total_rejetees = 0
    debut_global   = time.time()

    with engine_log.connect() as conn_log:
        log_id = log_demarrer_transaction(conn_log, NOM_PACKAGE)

        try:
            with engine_ods.connect() as conn_ods, engine_dwh.connect() as conn_dwh:
                for fait in FAITS:
                    print(f"--- [DWH] Chargement de {fait['table_dwh']} ---")
                    try:
                        df_source = etape1_extraire_ods_fait(conn_ods, fait["table_ods"], fait.get("col_date"))
                        if df_source is None:
                            log_enregistrer_erreur(
                                conn_log, log_id,
                                f"Table ODS vide : {fait['table_ods']}",
                                fait["table_ods"]
                            )
                            total_rejetees += 1
                            print()
                            continue

                        nb_source = len(df_source)

                        dims = etape2_charger_dimensions_lookup(conn_ods, conn_dwh, fait["lookups"])

                        jointures = [
                            {"df": dims[j["alias"]], "left_on": j["left_on"], "right_on": j["right_on"]}
                            for j in fait["jointures_config"]
                        ]
                        df_fait = etape3_resoudre_cles_surrogate(df_source, jointures)

                        # Compter les orphelins avant filtrage
                        masque_orphelin = df_fait[fait["cles_surrogate"]].isna().any(axis=1)
                        nb_orphelins    = int(masque_orphelin.sum())

                        df_fait    = etape4_filtrer_orphelins(df_fait, fait["cles_surrogate"])
                        df_inserer = etape5_preparer_colonnes_finales(df_fait, fait["colonnes_et_types"])
                        df_inserer = etape6_filtrer_doublons(df_inserer, conn_dwh, fait["table_dwh"], fait["cles_dedup"])

                        if df_inserer is None:
                            total_traitees += nb_source
                            total_rejetees += nb_orphelins
                            print()
                            continue

                        etape7_inserer_faits(df_inserer, fait["table_dwh"], engine_dwh, conn_dwh, fait.get("col_tri"))

                        total_traitees += nb_source
                        total_rejetees += nb_orphelins
                        print()

                    except Exception as e:
                        msg = f"Erreur sur fait {fait['table_dwh']} : {e}"
                        print(f"  [ERREUR] {msg}")
                        log_enregistrer_erreur(conn_log, log_id, str(e), fait["table_dwh"])
                        total_rejetees += 1
                        print()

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

    print("=== [DWH] Fin du chargement des tables de faits ===")


# ===========================================================================
# POINT D'ENTRÉE
# ===========================================================================

if __name__ == "__main__":
    charger_tous_les_faits()
