import sqlite3

connexion = sqlite3.connect("linkit_source.db")
curseur = connexion.cursor()

# 1. Voir 2 exemples pour quelques tables
for table in ["users", "posts", "comments", "follows"]:
    print(f"\n--- Exemples {table} ---")
    curseur.execute(f"SELECT * FROM {table} LIMIT 2")
    for ligne in curseur.fetchall():
        print(ligne)

# 2. Trouver les maximums avec GROUP BY
# Modèle SQL : SELECT colonne, COUNT(*) AS nb FROM table GROUP BY colonne ORDER BY nb DESC LIMIT 5

#  Top 5 des posts les plus commentés
curseur.execute("""
    SELECT post_id, COUNT(*) AS nb
    FROM comments
    GROUP BY post_id
    ORDER BY nb DESC
    LIMIT 5
""")
print("\nTop 5 posts les plus commentés :", curseur.fetchall())

# Top 5 des posts les plus likés
curseur.execute("""
    SELECT post_id, COUNT(*) AS nb
    FROM likes
    GROUP BY post_id
    ORDER BY nb DESC
    LIMIT 5
""")
print("\nTop 5 posts les plus likés :", curseur.fetchall())

# Top 5 des utilisateurs les plus suivis
curseur.execute("""
    SELECT followee_id, COUNT(*) AS nb
    FROM follows
    GROUP BY followee_id
    ORDER BY nb DESC
    LIMIT 5
""")
print("\nTop 5 utilisateurs les plus suivis :", curseur.fetchall())
connexion.close()