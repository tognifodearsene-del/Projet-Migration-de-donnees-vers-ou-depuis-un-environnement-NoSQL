import sqlite3

connexion = sqlite3.connect("linkit_source.db")
curseur = connexion.cursor()

def verifier(nom_test, requete_sql):
    curseur.execute(requete_sql)
    nb = curseur.fetchone()[0]
    print(f"{nom_test} : {nb}")

print("--- POSTS ---")
# IS NULL = la case est absente
verifier("Posts titre NULL", "SELECT COUNT(*) FROM posts WHERE title IS NULL")
# TRIM(x) = '' : le texte existe mais est vide ou ne contient que des espaces
verifier("Posts titre vide", "SELECT COUNT(*) FROM posts WHERE TRIM(title) = ''")
verifier("Posts contenu NULL ou vide",
         "SELECT COUNT(*) FROM posts WHERE content IS NULL OR TRIM(content) = ''")

print("\n--- COMMENTAIRES ---")
verifier("Commentaires contenu NULL", "SELECT COUNT(*) FROM comments WHERE content IS NULL")
verifier("Commentaires contenu vide", "SELECT COUNT(*) FROM comments WHERE TRIM(content) = ''")

print("\n--- UTILISATEURS ---")
verifier("Users sans ville",
         "SELECT COUNT(*) FROM users WHERE city IS NULL OR TRIM(city) = ''")
verifier("Users sans entreprise",
         "SELECT COUNT(*) FROM users WHERE company IS NULL OR TRIM(company) = ''")
verifier("Users sans bio",
         "SELECT COUNT(*) FROM users WHERE bio IS NULL OR TRIM(bio) = ''")

print("\n--- REGLES METIER ---")
# Quelqu'un qui se suit lui-même
verifier("Auto-abonnements", "SELECT COUNT(*) FROM follows WHERE follower_id = followee_id")
# Quelqu'un qui s'écrit à lui-même
verifier("Auto-messages", "SELECT COUNT(*) FROM messages WHERE from_user = to_user")


print("\n--- ORPHELINS ---")
verifier("Commentaires vers un post inexistant",
         "SELECT COUNT(*) FROM comments WHERE post_id NOT IN (SELECT id FROM posts)")


print("\n--- DATES IMPOSSIBLES ---")
verifier("Posts créés avant l'inscription de l'auteur",
         """SELECT COUNT(*) FROM posts p
            JOIN users u ON p.author_id = u.id
            WHERE p.created_at < u.created_at""")


print("\n--- LIKES ---")
verifier(" Likes  vers un post inexistant",
         "SELECT COUNT(*) FROM likes WHERE post_id NOT IN (SELECT id FROM posts)")

print("\n--- FOLLOWS ---")
verifier(" Follows  vers un compte inexistant",
         "SELECT COUNT(*) FROM follows WHERE followee_id NOT IN (SELECT id FROM users)")

verifier("Follows dont le follower n'existe pas",
         "SELECT COUNT(*) FROM follows WHERE follower_id NOT IN (SELECT id FROM users)")


print("\n--- DATES IMPOSSIBLES ---")
verifier("Commentaires avant leur post",
         """SELECT COUNT(*) FROM comments c
            JOIN posts p ON c.post_id = p.id
            WHERE c.created_at < p.created_at""")

verifier("Likes avant leur post ",
         """SELECT COUNT(*) FROM likes l
            JOIN posts p ON l.post_id = p.id
            WHERE l.created_at < p.created_at""")


curseur.execute("SELECT city, COUNT(*) FROM users GROUP BY city ORDER BY city")
for ligne in curseur.fetchall():
    print(repr(ligne[0]), ligne[1])

verifier("Commentaires avant l'incription de leur auteurs",
         """SELECT COUNT(*) FROM comments c
            JOIN users u ON c.user_id = u.id
            WHERE c.created_at < u.created_at""")

verifier("Follows avant l'inscription du follower ",
         """SELECT COUNT(*) FROM follows f
            JOIN users u ON f.follower_id = u.id
            WHERE f.created_at < u.created_at""")

verifier("Follows avant l'inscription du followee",
         """SELECT COUNT(*) FROM follows f
            JOIN users u ON f.followee_id = u.id
            WHERE f.created_at < u.created_at""")

connexion.close()