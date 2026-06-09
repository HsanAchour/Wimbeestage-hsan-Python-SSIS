"""
fonctionnalites.py
==================
Bibliothèque de fonctions réutilisables pour le pipeline ETL.
Chaque fonction représente une étape indépendante du processus de chargement.

Utilisée par :
    - load_dimensions.py  (5 étapes)
    - load_facts.py       (7 étapes)
"""

import pandas as pd
from sqlalchemy import text


# ===========================================================================
# HELPER INTERNE
# ===========================================================================

def _suffixe(col, df, suffix):
    """
    Retourne 'col_<suffix>' si cette colonne existe dans df,
    sinon retourne 'col' tel quel (cas où le merge n'a pas renommé).
    Évite de dupliquer cette logique dans etape5_mettre_a_jour.
    """
    candidate = f"{col}_{suffix}"
    return candidate if candidate in df.columns else col


# ===========================================================================
# ÉTAPE COMMUNE : EXTRACTION D'UNE TABLE (ODS ou DWH)
# ===========================================================================

def extraire_table(conn, table, col_date=None, message_vide=None):
    """
    Lecture d'une table SQL vers un DataFrame.

    Paramètres
    ----------
    conn        : connexion SQLAlchemy active
    table       : nom de la table sans schéma (ex: 'ODS_clients')
    col_date    : colonne à convertir en datetime DD/MM/YYYY (optionnel)
    message_vide: message à afficher si la table est vide ; si None, retourne
                  simplement un DataFrame vide sans message ni arrêt.

    Retourne None si `message_vide` est fourni et la table est vide,
    sinon retourne le DataFrame (éventuellement vide).
    """
    df = pd.read_sql(text(f"SELECT * FROM dbo.{table}"), con=conn)
    if df.empty and message_vide:
        print(f"  ATTENTION: {message_vide}")
        return None
    if col_date and col_date in df.columns:
        df[col_date] = pd.to_datetime(df[col_date], dayfirst=True)
    return df


# ===========================================================================
# ÉTAPES DIMENSIONS (load_dimensions.py)
# ===========================================================================

def etape1_extraire_ods(conn_ods, table_ods):
    """
    ÉTAPE 1 – EXTRACTION DES DONNÉES SOURCES (ODS)
    Retourne None si la table est vide (arrêt du traitement).
    """
    return extraire_table(
        conn_ods, table_ods,
        message_vide=f"{table_ods} est vide. Traitement annulé."
    )


def etape2_extraire_dwh(conn_dwh, table_dwh, colonnes_vides):
    """
    ÉTAPE 2 – EXTRACTION DES DONNÉES CIBLES EXISTANTES (DWH)
    Si la table DWH n'existe pas encore, retourne un DataFrame vide structuré.
    """
    try:
        return extraire_table(conn_dwh, table_dwh)
    except Exception:
        return pd.DataFrame(columns=colonnes_vides)


def etape3_detecter_nouveaux(df_ods, df_dim, cle):
    """
    ÉTAPE 3 – DÉTECTION DES NOUVEAUX ENREGISTREMENTS (Lookup SSIS)
    LEFT JOIN ODS ↔ DWH sur `cle` → retourne uniquement les lignes absentes du DWH.
    """
    df_dim_cle = df_dim[[cle]] if not df_dim.empty else pd.DataFrame(columns=[cle])
    df_merge   = pd.merge(df_ods, df_dim_cle, on=cle, how='left', indicator=True)
    return df_merge[df_merge['_merge'] == 'left_only'].drop(columns=['_merge'])


def etape4_inserer_nouveaux(df_nouveaux, colonnes_cibles, table_dwh, engine_dwh):
    """
    ÉTAPE 4 – INSERTION DES NOUVEAUX ENREGISTREMENTS (branche INSERT)
    Insère en mode append ; ne touche pas aux lignes existantes.
    """
    if df_nouveaux.empty:
        print(f"  Aucun nouvel enregistrement à insérer dans {table_dwh}.")
        return
    df_inserer = df_nouveaux[colonnes_cibles].copy()
    df_inserer.to_sql(table_dwh, con=engine_dwh, schema='dbo', if_exists='append', index=False)
    print(f"  » [INSERT] {len(df_inserer)} ligne(s) ajoutée(s) dans {table_dwh}.")


def etape5_mettre_a_jour(df_ods, df_dim, cle, colonnes_maj, table_dwh, conn_dwh):
    """
    ÉTAPE 5 – MISE À JOUR SCD TYPE 1
    INNER JOIN ODS ↔ DWH sur `cle` ; UPDATE pour chaque ligne dont
    au moins une colonne a changé.

    colonnes_maj : dict { colonne_dwh: colonne_ods }
                   Mettre None comme valeur si les noms sont identiques.
    """
    if df_dim.empty:
        return

    df_inner = pd.merge(df_ods, df_dim, on=cle, how='inner', suffixes=('_ods', '_dim'))
    if df_inner.empty:
        return

    # Masque vectorisé : au moins une colonne a changé
    masque_global = pd.Series(False, index=df_inner.index)
    for col_dwh, col_ods in colonnes_maj.items():
        col_base       = col_ods if col_ods else col_dwh
        col_ods_suffix = _suffixe(col_base, df_inner, 'ods')
        col_dim_suffix = _suffixe(col_base, df_inner, 'dim')
        if col_ods_suffix in df_inner.columns and col_dim_suffix in df_inner.columns:
            masque_global |= df_inner[col_ods_suffix] != df_inner[col_dim_suffix]

    lignes_modifiees = df_inner[masque_global]
    if lignes_modifiees.empty:
        return

    set_parts  = [f"{col_dwh} = :{col_dwh}" for col_dwh in colonnes_maj]
    sql_update = text(
        f"UPDATE dbo.{table_dwh} SET {', '.join(set_parts)} WHERE {cle} = :{cle}"
    )

    for _, ligne in lignes_modifiees.iterrows():
        params = {cle: ligne[cle]}
        for col_dwh, col_ods in colonnes_maj.items():
            col_base       = col_ods if col_ods else col_dwh
            col_ods_suffix = _suffixe(col_base, ligne.index.tolist(), 'ods')
            # _suffixe attend un df.columns ; on adapte pour une Series
            candidate      = f"{col_base}_ods"
            params[col_dwh] = ligne[candidate] if candidate in ligne.index else ligne[col_base]
        conn_dwh.execute(sql_update, params)

    conn_dwh.commit()
    print(f"  » [UPDATE] {len(lignes_modifiees)} ligne(s) mise(s) à jour dans {table_dwh}.")


# ===========================================================================
# ÉTAPES FAITS (load_facts.py)
# ===========================================================================

def etape1_extraire_ods_fait(conn_ods, table_ods, col_date=None):
    """
    ÉTAPE 1 – EXTRACTION DE LA TABLE DE FAITS ODS
    Normalise `col_date` en datetime si fourni. Retourne None si vide.
    """
    return extraire_table(
        conn_ods, table_ods,
        col_date=col_date,
        message_vide=f"{table_ods} est vide. Aucune donnée à charger."
    )


def etape2_charger_dimensions_lookup(conn_ods, conn_dwh, lookups):
    """
    ÉTAPE 2 – CHARGEMENT DES DIMENSIONS POUR LES LOOKUPS
    Charge N tables en une passe ; retourne un dict { alias: DataFrame }.

    Chaque entrée de `lookups` :
        connexion : 'ods' | 'dwh'
        table     : 'dbo.NomTable'
        select    : colonnes SQL (défaut '*')
        alias     : clé dans le dict résultat
        col_date  : colonne date à normaliser (optionnel)
    """
    resultats = {}
    for lkp in lookups:
        conn = conn_ods if lkp['connexion'] == 'ods' else conn_dwh
        df   = pd.read_sql(
            text(f"SELECT {lkp.get('select', '*')} FROM {lkp['table']}"),
            con=conn
        )
        if 'col_date' in lkp:
            df[lkp['col_date']] = pd.to_datetime(df[lkp['col_date']])
        resultats[lkp['alias']] = df
    return resultats


def etape3_resoudre_cles_surrogate(df_fait, jointures):
    """
    ÉTAPE 3 – RÉSOLUTION DES CLÉS SURROGATE
    Série de LEFT JOIN pour résoudre les clés naturelles en clés surrogate.

    Chaque entrée de `jointures` :
        df       : DataFrame de la dimension
        left_on  : colonne(s) dans df_fait
        right_on : colonne(s) dans df_dim (défaut = left_on)
        how      : type de jointure (défaut 'left')
    """
    df = df_fait.copy()
    for j in jointures:
        df = df.merge(
            j['df'],
            left_on =j['left_on'],
            right_on=j.get('right_on', j['left_on']),
            how     =j.get('how', 'left')
        )
    return df


def etape4_filtrer_orphelins(df_fait, cles_surrogate):
    """
    ÉTAPE 4 – FILTRAGE DES LIGNES ORPHELINES
    Supprime les lignes dont au moins une clé surrogate est NULL.
    Utilise .isna().any(axis=1) — entièrement vectorisé.
    """
    masque_orphelin = df_fait[cles_surrogate].isna().any(axis=1)
    nb = masque_orphelin.sum()
    if nb > 0:
        print(f"  [AVERTISSEMENT] {nb} ligne(s) ignorée(s) : clé dimension introuvable.")
        df_fait = df_fait[~masque_orphelin]
    return df_fait


def etape5_preparer_colonnes_finales(df_fait, colonnes_et_types):
    """
    ÉTAPE 5 – PRÉPARATION DES COLONNES FINALES
    Sélectionne les colonnes et applique les conversions de types.

    colonnes_et_types : dict ordonné { 'colonne': type }
    """
    df = df_fait[list(colonnes_et_types)].copy()
    return df.astype(colonnes_et_types)


def etape6_filtrer_doublons(df_inserer, conn_dwh, table_dwh, cles_dedup):
    """
    ÉTAPE 6 – SUPPRESSION DES DOUBLONS (NOT EXISTS SQL)
    Délègue le filtre anti-doublon directement à SQL Server via une
    table temporaire + NOT EXISTS, évitant de rapatrier toute la table
    de faits en mémoire Python.

    Retourne None si toutes les lignes sont déjà présentes.
    """
    try:
        # Créer une table temporaire avec les candidats à insérer
        df_inserer.to_sql('#candidats', con=conn_dwh, if_exists='replace', index=False)

        # Construire la condition NOT EXISTS sur les clés de déduplication
        condition = " AND ".join(
            f"f.{c} = c.{c}" for c in cles_dedup
        )
        sql = text(f"""
            SELECT c.*
            FROM   #candidats c
            WHERE  NOT EXISTS (
                SELECT 1
                FROM   dbo.{table_dwh} f
                WHERE  {condition}
            )
        """)
        df_nouveaux = pd.read_sql(sql, con=conn_dwh)

        if df_nouveaux.empty:
            print(f"  [INFO] Aucune nouvelle ligne à insérer dans {table_dwh} (données déjà présentes).")
            return None
        return df_nouveaux

    except Exception as e:
        # Première insertion ou table inexistante : on insère tout
        print(f"  [INFO] Table {table_dwh} vide ou première insertion : {e}")
        return df_inserer


def etape7_inserer_faits(df_inserer, table_dwh, engine_dwh, conn_dwh, col_tri=None):
    """
    ÉTAPE 7 – INSERTION DANS LA TABLE DE FAITS
    Tri optionnel par `col_tri`, puis insert append + commit.
    """
    if col_tri and col_tri in df_inserer.columns:
        df_inserer = df_inserer.sort_values(by=col_tri).reset_index(drop=True)

    df_inserer.to_sql(
        table_dwh,
        con=engine_dwh,
        schema='dbo',
        if_exists='append',
        index=False
    )
    conn_dwh.commit()
    print(f"  [INSERT] {len(df_inserer)} ligne(s) insérée(s) dans {table_dwh}.")

# ===========================================================================
# FONCTIONS DE LOGGING — BASE DE DONNÉES LOG_DB
# ===========================================================================

import datetime


def log_demarrer_transaction(conn_log, nom_package: str) -> int:
    """
    Insère une nouvelle ligne dans dbo.transaction_log au démarrage d'un package ETL.
    Retourne le log_id généré (PK auto-incrémentée).
    """
    # SET NOCOUNT ON obligatoire avec pyodbc + OUTPUT INSERTED sur SQL Server
    sql = text("""
        SET NOCOUNT ON;
        INSERT INTO dbo.transaction_log (nom_package, date, statut)
        OUTPUT INSERTED.log_id
        VALUES (:nom_package, :date, :statut);
        SET NOCOUNT OFF;
    """)
    result = conn_log.execute(sql, {
        "nom_package": nom_package,
        "date"       : datetime.date.today(),
        "statut"     : "EN_COURS",
    })
    row = result.fetchone()
    conn_log.commit()
    log_id = row[0]
    print(f"  [LOG] Transaction démarrée — log_id={log_id}, package='{nom_package}'")
    return log_id

def log_terminer_transaction(conn_log, log_id: int, statut: str = "SUCCES"):
    """
    Met à jour le statut final d'une transaction dans dbo.transaction_log.

    Paramètres
    ----------
    conn_log : connexion SQLAlchemy active sur LOG_DB
    log_id   : identifiant retourné par log_demarrer_transaction
    statut   : 'SUCCES' ou 'ECHEC' (défaut : 'SUCCES')
    """
    sql = text("""
        UPDATE dbo.transaction_log
        SET    statut = :statut
        WHERE  log_id = :log_id
    """)
    conn_log.execute(sql, {"statut": statut, "log_id": log_id})
    conn_log.commit()
    print(f"  [LOG] Transaction terminée — log_id={log_id}, statut='{statut}'")


def log_enregistrer_details(conn_log, log_id: int,
                             lignes_traitees: int,
                             lignes_rejetees: int,
                             duree_secondes: float):
    """
    Insère les détails d'exécution dans dbo.transaction_details.

    Paramètres
    ----------
    conn_log         : connexion SQLAlchemy active sur LOG_DB
    log_id           : identifiant de la transaction (FK)
    lignes_traitees  : nombre total de lignes traitées
    lignes_rejetees  : nombre de lignes rejetées / ignorées
    duree_secondes   : durée d'exécution en secondes (float)
    """
    sql = text("""
        INSERT INTO dbo.transaction_details
            (lignes_traitees, lignes_rejetees, duree, log_id)
        VALUES
            (:lignes_traitees, :lignes_rejetees, :duree, :log_id)
    """)
    conn_log.execute(sql, {
        "lignes_traitees": lignes_traitees,
        "lignes_rejetees": lignes_rejetees,
        "duree"          : round(duree_secondes, 2),
        "log_id"         : log_id,
    })
    conn_log.commit()
    print(f"  [LOG] Détails enregistrés — log_id={log_id}, "
          f"traitées={lignes_traitees}, rejetées={lignes_rejetees}, "
          f"durée={duree_secondes:.2f}s")


def log_enregistrer_erreur(conn_log, log_id: int,
                            erreur: str,
                            ligne_concernee: str = None):
    """
    Insère une erreur dans dbo.transaction_errors.

    Paramètres
    ----------
    conn_log        : connexion SQLAlchemy active sur LOG_DB
    log_id          : identifiant de la transaction (FK)
    erreur          : message d'erreur (tronqué à 500 caractères)
    ligne_concernee : identifiant ou valeur de la ligne problématique (optionnel, max 50 chars)
    """
    sql = text("""
        INSERT INTO dbo.transaction_errors
            (erreurs_rencontrees, ligne_concernee, log_id)
        VALUES
            (:erreur, :ligne_concernee, :log_id)
    """)
    conn_log.execute(sql, {
        "erreur"         : str(erreur)[:500],
        "ligne_concernee": str(ligne_concernee)[:50] if ligne_concernee else None,
        "log_id"         : log_id,
    })
    conn_log.commit()
    print(f"  [LOG] Erreur enregistrée — log_id={log_id}, erreur='{str(erreur)[:80]}...'")
