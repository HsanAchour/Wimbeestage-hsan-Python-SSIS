import os
import sys
import time
import pandas as pd
from pathlib import Path
from sqlalchemy import text

# Ajout du chemin racine du projet pour les imports
sys.path.insert(0, str(Path(__file__).parent.parent.resolve()))
from config.connexion import get_engine
from scripts.fonctionnalites import (
    log_demarrer_transaction,
    log_terminer_transaction,
    log_enregistrer_details,
    log_enregistrer_erreur,
)

NOM_PACKAGE = "load_ods.py"


def charger_fichiers_vers_ods():
    print("--- Debut de la synchronisation des fichiers sources ---")

    # Connexion ODS via le fichier unique de connexion
    engine_ods = get_engine('ods')
    engine_log = get_engine('log')

    # Détection dynamique des dossiers (path file au lieu de chemin d'accès classique)
    dossier_du_script = Path(__file__).parent.resolve()
    racine_projet     = dossier_du_script.parent
    dossier_csv       = racine_projet / "input_csv"

    # Cartographie des fichiers CSV vers leurs tables ODS cibles
    fichiers_sources = {
        'categories.csv'  : 'ODS_categories',
        'clients.csv'     : 'ODS_clients',
        'products.csv'    : 'ODS_products',
        'regions.csv'     : 'ODS_regions',
        'sales.csv'       : 'ODS_sales',
        'salespersons.csv': 'ODS_salespersons',
        'stock.csv'       : 'ODS_stock',
    }

    total_traitees = 0
    total_rejetees = 0
    debut_global   = time.time()

    with engine_log.connect() as conn_log:
        log_id = log_demarrer_transaction(conn_log, NOM_PACKAGE)

        try:
            for fichier, table_ods in fichiers_sources.items():
                chemin_complet_csv = dossier_csv / fichier

                if not chemin_complet_csv.exists():
                    msg = f"Le fichier {fichier} n'existe pas à l'emplacement : {chemin_complet_csv}"
                    print(f"  [ALERTE ODS] {msg}")
                    print("               Passage au fichier suivant...")
                    log_enregistrer_erreur(conn_log, log_id, msg, fichier)
                    total_rejetees += 1
                    continue

                try:
                    # EXTRACTION : Lecture du CSV
                    df = pd.read_csv(chemin_complet_csv, sep=';', encoding='utf-8')

                    # TRANSFORMATION : Nettoyage des espaces sur les colonnes texte
                    cols_texte = df.select_dtypes(include=['object']).columns
                    for col in cols_texte:
                        df[col] = df[col].astype(str).str.strip()

                    # TRUNCATE + APPEND
                    with engine_ods.connect() as connexion:
                        connexion.execute(text(f"TRUNCATE TABLE dbo.{table_ods}"))
                        connexion.commit()

                    df.to_sql(table_ods, con=engine_ods, if_exists='append', index=False)
                    print(f" Table '{table_ods}' videe (TRUNCATE) et synchronisee avec succes ({len(df)} lignes).")
                    total_traitees += len(df)

                except Exception as e:
                    msg = f"Impossible de traiter le fichier {fichier} : {e}"
                    print(f"  [ERREUR ODS] {msg}")
                    log_enregistrer_erreur(conn_log, log_id, str(e), fichier)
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


if __name__ == "__main__":
    charger_fichiers_vers_ods()
