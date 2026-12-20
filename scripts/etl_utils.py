import logging
import sqlite3
from datetime import datetime


def init_logger(nom_fichier="migration.log"):
    """Configure un journal qui écrit à la fois dans la console et dans migration.log."""
    logger = logging.getLogger("linkit_etl")
    logger.setLevel(logging.INFO)
    if not logger.handlers:
        fmt = logging.Formatter("%(asctime)s | %(levelname)s | %(message)s")
        fh = logging.FileHandler(nom_fichier, encoding="utf-8")
        fh.setFormatter(fmt)
        logger.addHandler(fh)
        sh = logging.StreamHandler()
        sh.setFormatter(fmt)
        logger.addHandler(sh)
    return logger


def parse_date(date_str):
    """Convertit '2026-01-21' ou '2026-04-27 07:08:48.031974' en objet datetime."""
    if not date_str:
        return None
    return datetime.fromisoformat(date_str)


def nettoyer_texte(valeur):
    """
    Conserver + Normaliser + Marquer.
    Retourne (texte_normalise, is_empty, empty_type).
    """
    if valeur is None:
        return (None, True, "null")
    elif valeur.strip() == "":
        return (None, True, "empty")
    else:
        return (valeur, False, None)


def log_migration_sqlite(db_path, script, status, count):
    """Enregistre une ligne de suivi dans la table migrations_log de SQLite."""
    run_at = datetime.now().isoformat(timespec="seconds")
    con = sqlite3.connect(db_path)
    try:
        con.execute(
            "INSERT INTO migrations_log (script, run_at, status, count) VALUES (?, ?, ?, ?)",
            (script, run_at, status, count),
        )
        con.commit()
    finally:
        con.close()


def log_migration_mongo(db, script, source, status, count, duration_sec, anomalies=None, error=None):
    """Enregistre un suivi détaillé dans la collection migrations_log de MongoDB."""
    db["migrations_log"].insert_one({
        "script": script,
        "source": source,
        "run_at": datetime.now(),
        "status": status,
        "count": count,
        "duration_sec": round(duration_sec, 2),
        "anomalies": anomalies or {},
        "error": error,
    })


# --- Petit test rapide (ne modifie aucune base) ---
if __name__ == "__main__":
    log = init_logger()
    log.info("Test du logger OK")
    print("Date courte :", repr(parse_date("2026-01-21")))
    print("Date longue :", repr(parse_date("2026-04-27 07:08:48.031974")))
    print("Texte None  :", nettoyer_texte(None))
    print("Texte vide  :", nettoyer_texte("   "))
    print("Texte OK    :", nettoyer_texte("Bonjour"))