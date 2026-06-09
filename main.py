import sys
import subprocess
from pathlib import Path
import time

# Configuration encodage UTF-8
import os
os.environ['PYTHONIOENCODING'] = 'utf-8'

# Obtenir le répertoire racine du projet
racine_projet = Path(__file__).parent.resolve()
dossier_scripts = racine_projet / "scripts"

def executer_script(nom_script):
    """Exécute un script Python et affiche les résultats"""
    chemin_script = dossier_scripts / nom_script
    
    if not chemin_script.exists():
        print(f"[ERREUR] Le fichier {nom_script} n'existe pas a {chemin_script}")
        return False
    
    print(f"\n{'='*70}")
    print(f">>> Execution de : {nom_script}")
    print(f"{'='*70}")
    
    try:
        # Exécuter le script avec Python
        resultat = subprocess.run(
            [sys.executable, str(chemin_script)],
            capture_output=True,
            text=True,
            timeout=300  # Timeout de 5 minutes par script
        )
        
        # Afficher la sortie
        if resultat.stdout:
            print(resultat.stdout)
        
        # Afficher les erreurs s'il y en a
        if resultat.stderr:
            print("ERREURS/AVERTISSEMENTS :")
            print(resultat.stderr)
        
        # Vérifier le code de retour
        if resultat.returncode == 0:
            print(f"[OK] {nom_script} execute avec succes.")
            return True
        else:
            print(f"[ERREUR] {nom_script} a rencontre une erreur (code {resultat.returncode}).")
            return False
            
    except subprocess.TimeoutExpired:
        print(f"[ERREUR] {nom_script} a depasse le delai d'execution (5 minutes).")
        return False
    except Exception as e:
        print(f"[ERREUR] lors de l'execution de {nom_script} : {e}")
        return False


def main():
    """Orchestration du pipeline ETL complet"""
    print("\n" + "="*70)
    print("  [DEMARRAGE] PIPELINE ETL")
    print("="*70)
    
    temps_debut = time.time()
    
    # Étape 1 : Charger les fichiers CSV vers l'ODS
    print("\n[ETAPE 1/3] Synchronisation des fichiers CSV vers ODS")
    succes_ods = executer_script("load_ods.py")
    
    if not succes_ods:
        print("\n[ERREUR] Pipeline arrete : Impossible de charger les donnees ODS.")
        return False
    
    time.sleep(2)  # Petit délai entre les étapes
    
    # Étape 2 : Charger les dimensions dans le DWH
    print("\n[ETAPE 2/3] Chargement des dimensions dans le DWH")
    succes_dimensions = executer_script("load_dimensions.py")
    
    if not succes_dimensions:
        print("\n[ERREUR] Pipeline arrete : Impossible de charger les dimensions.")
        return False
    
    time.sleep(2)  # Petit délai entre les étapes
    
    # Étape 3 : Charger les tables de faits dans le DWH
    print("\n[ETAPE 3/3] Chargement des tables de faits dans le DWH")
    succes_faits = executer_script("load_facts.py")
    
    if not succes_faits:
        print("\n[ERREUR] Pipeline arrete : Impossible de charger les faits.")
        return False
    
    # Résumé final
    temps_fin = time.time()
    temps_total = temps_fin - temps_debut
    
    print("\n" + "="*70)
    print("  [SUCCES] PIPELINE ETL COMPLETE AVEC SUCCES")
    print("="*70)
    print(f"Temps total d'execution : {temps_total:.2f} secondes ({temps_total/60:.2f} minutes)")
    print("\nResume :")
    print("  [OK] ODS synchronisee avec les fichiers CSV")
    print("  [OK] Dimensions chargees dans le DWH")
    print("  [OK] Tables de faits chargees dans le DWH")
    print("\nLes donnees sont maintenant disponibles dans SQL Server.")
    print("="*70 + "\n")
    
    return True


if __name__ == "__main__":
    succes = main()
    
    # Code de sortie
    if succes:
        sys.exit(0)  # Succès
    else:
        sys.exit(1)  # Erreur
