import shutil
import sqlite3
import time
from collections import defaultdict, deque

SOURCE_DB = "linkit_source.db"
INDEXED_DB = "linkit_source_indexed.db"

# 1. Copier linkit_source.db -> linkit_source_indexed.db (sans jamais modifier la source)
print(f"Copie de {SOURCE_DB} -> {INDEXED_DB}...")
t0 = time.perf_counter()
shutil.copy2(SOURCE_DB, INDEXED_DB)

con = sqlite3.connect(INDEXED_DB)
cur = con.cursor()

# 2. Ajouter les 9 index secondaires pertinents pour les requêtes Q1 à Q10
index_sql = [
    "CREATE INDEX IF NOT EXISTS idx_follows_followee ON follows(followee_id, follower_id)",
    "CREATE INDEX IF NOT EXISTS idx_posts_author_date ON posts(author_id, created_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_posts_created ON posts(created_at)",
    "CREATE INDEX IF NOT EXISTS idx_comments_user ON comments(user_id)",
    "CREATE INDEX IF NOT EXISTS idx_comments_post ON comments(post_id)",
    "CREATE INDEX IF NOT EXISTS idx_likes_post ON likes(post_id)",
    "CREATE INDEX IF NOT EXISTS idx_likes_created ON likes(created_at)",
    "CREATE INDEX IF NOT EXISTS idx_post_tags_tag ON post_tags(tag_id, post_id)",
    "CREATE INDEX IF NOT EXISTS idx_users_city ON users(city)",
]
for sql in index_sql:
    cur.execute(sql)
cur.execute("ANALYZE")
con.commit()
print(f"9 index secondaires + ANALYZE créés en {time.perf_counter() - t0:.2f}s.\n")

# 3. Vérifier le profil de U = 1 (Lokesh Diop) et son voisinage
u_info = cur.execute("SELECT id, pseudo, full_name, city FROM users WHERE id = 1").fetchone()
print("=== UTILISATEUR DE TEST U = 1 ===")
print("Profil :", u_info)

adj = defaultdict(list)
for f1, f2 in cur.execute("SELECT follower_id, followee_id FROM follows"):
    adj[f1].append(f2)

# Parcours en largeur (BFS) depuis A = 1 jusqu'à profondeur 5
dist = {1: 0}
q = deque([1])
while q:
    node = q.popleft()
    if dist[node] >= 5:
        continue
    for nxt in adj[node]:
        if nxt not in dist:
            dist[nxt] = dist[node] + 1
            q.append(nxt)

par_distance = defaultdict(list)
for uid, d in dist.items():
    par_distance[d].append(uid)

print("\n=== DISTANCES DEPUIS U = 1 (pour Q1 et Q3) ===")
for d in range(1, 6):
    exemples = sorted(par_distance[d])[:5]
    print(f"Distance {d} : {len(par_distance[d])} comptes (exemples d'IDs : {exemples})")

# Vérifier Q1 avec filtre même ville (Paris)
fof_ids = par_distance[2]
placeholders = ",".join("?" * len(fof_ids))
fof_paris = cur.execute(
    f"SELECT COUNT(*) FROM users WHERE id IN ({placeholders}) AND city = ?",
    (*fof_ids, u_info[3]),
).fetchone()[0]
print(f"Amis d'amis (distance 2) dans la même ville ({u_info[3]}) : {fof_paris}")

# 4. Vérifier le seuil de likes idéal pour Q10 (posts des amis d'amis de U = 1)
print("\n=== SEUILS DE LIKES POUR Q10 (posts des amis d'amis de U = 1) ===")
for seuil in (4, 5, 6, 7):
    nb = cur.execute(
        f"""
        SELECT COUNT(*) FROM (
            SELECT p.id
            FROM posts p
            JOIN likes l ON l.post_id = p.id
            WHERE p.author_id IN ({placeholders})
            GROUP BY p.id
            HAVING COUNT(*) >= ?
        )
        """,
        (*fof_ids, seuil),
    ).fetchone()[0]
    print(f"Posts avec likes >= {seuil} : {nb}")

# 5. Vérifier la plage de dates (pour les variations 'N derniers jours')
print("\n=== PLAGES DE DATES ===")
print("posts.created_at :", cur.execute("SELECT MIN(created_at), MAX(created_at) FROM posts").fetchone())
print("likes.created_at :", cur.execute("SELECT MIN(created_at), MAX(created_at) FROM likes").fetchone())

con.close()