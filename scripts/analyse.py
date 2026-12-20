import sqlite3

# On se connecte à la base de données
connexion = sqlite3.connect("linkit_source.db")
curseur = connexion.cursor()

# On demande la liste des tables
curseur.execute("SELECT name FROM sqlite_master WHERE type='table';")
tables = curseur.fetchall()

print("Tables trouvées :", tables)
for table in tables:
    nom = table[0]
    curseur.execute(f"SELECT COUNT(*) FROM {nom}")
    nb = curseur.fetchone()[0]
    print(nom, ":", nb, "lignes")


print("\n--- SCHEMAS DES TABLES ---")
curseur.execute("SELECT name, sql FROM sqlite_master WHERE type='table';")
for nom, sql in curseur.fetchall():
    print(f"\n=== {nom} ===")
    print(sql)

print("\n--- INDEX EXISTANTS ---")
curseur.execute("SELECT name, tbl_name, sql FROM sqlite_master WHERE type='index';")
for nom_idx, table, sql in curseur.fetchall():
    print(f"- {nom_idx} (sur {table}) -> {sql}")
connexion.close()