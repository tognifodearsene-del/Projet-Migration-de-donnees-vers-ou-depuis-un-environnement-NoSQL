import json
import sqlite3
import statistics
import time
from neo4j import GraphDatabase

RAW_DB = "linkit_source.db"
IDX_DB = "linkit_source_indexed.db"
NEO4J_URI = "bolt://localhost:7687"
NEO4J_AUTH = ("neo4j", "password")

# Paramètres fixes validés à l'étape 4.0
U = 1
A, B = 1, 751
SEUIL_Q10 = 6
N_RUNS = 5


def mesurer(fn, n_runs=N_RUNS):
    """1 chauffe (warm-up) + n_runs exécutions -> (resultat, mediane_ms, moyenne_ms)."""
    res = fn()
    temps = []
    for _ in range(n_runs):
        t0 = time.perf_counter()
        res = fn()
        temps.append((time.perf_counter() - t0) * 1000.0)
    return res, statistics.median(temps), statistics.mean(temps)


def run_sql(con, sql, params=()):
    return con.execute(sql, params).fetchall()


def run_cypher(session, cypher, params=None):
    return [tuple(r.values()) for r in session.run(cypher, **(params or {}))]


# =============================================================================
# DÉFINITION DES 8 REQUÊTES GRAPHE (SQLite vs Cypher strictement équivalentes)
# =============================================================================
REQUETES = [
    {
        "code": "Q1",
        "nom": "Amis d'amis (distance 2, hors U et suivis)",
        "sql": """
            SELECT f2.followee_id AS uid, u.pseudo, u.city, COUNT(DISTINCT f1.followee_id) AS nb_communs
            FROM follows f1
            JOIN follows f2 ON f1.followee_id = f2.follower_id
            JOIN users u ON u.id = f2.followee_id
            WHERE f1.follower_id = ?
              AND f2.followee_id != ?
              AND f2.followee_id NOT IN (SELECT followee_id FROM follows WHERE follower_id = ?)
            GROUP BY f2.followee_id, u.pseudo, u.city
            ORDER BY nb_communs DESC, f2.followee_id ASC
        """,
        "sql_params": (U, U, U),
        "cypher": """
            MATCH (u:User {id: $uid})-[:FOLLOWS]->(ami:User)-[:FOLLOWS]->(reco:User)
            WHERE reco.id <> $uid AND NOT (u)-[:FOLLOWS]->(reco)
            RETURN reco.id AS uid, reco.pseudo AS pseudo, reco.city AS city, COUNT(DISTINCT ami) AS nb_communs
            ORDER BY nb_communs DESC, uid ASC
        """,
        "cypher_params": {"uid": U},
    },
    {
        "code": "Q1_var",
        "nom": "Var Q1 : Amis d'amis dans la même ville (Paris)",
        "sql": """
            SELECT f2.followee_id AS uid, u.pseudo, u.city, COUNT(DISTINCT f1.followee_id) AS nb_communs
            FROM follows f1
            JOIN follows f2 ON f1.followee_id = f2.follower_id
            JOIN users u0 ON u0.id = f1.follower_id
            JOIN users u ON u.id = f2.followee_id
            WHERE f1.follower_id = ?
              AND f2.followee_id != ?
              AND u0.city IS NOT NULL AND u.city = u0.city
              AND f2.followee_id NOT IN (SELECT followee_id FROM follows WHERE follower_id = ?)
            GROUP BY f2.followee_id, u.pseudo, u.city
            ORDER BY nb_communs DESC, f2.followee_id ASC
        """,
        "sql_params": (U, U, U),
        "cypher": """
            MATCH (u:User {id: $uid})-[:FOLLOWS]->(ami:User)-[:FOLLOWS]->(reco:User)
            WHERE reco.id <> $uid
              AND u.city IS NOT NULL AND reco.city = u.city
              AND NOT (u)-[:FOLLOWS]->(reco)
            RETURN reco.id AS uid, reco.pseudo AS pseudo, reco.city AS city, COUNT(DISTINCT ami) AS nb_communs
            ORDER BY nb_communs DESC, uid ASC
        """,
        "cypher_params": {"uid": U},
    },
    {
        "code": "Q2",
        "nom": "Top 10 influence (abonnés + likes reçus)",
        "sql": """
            WITH fol AS (
                SELECT followee_id AS uid, COUNT(*) AS nb_abonnes
                FROM follows GROUP BY followee_id
            ),
            lks AS (
                SELECT p.author_id AS uid, COUNT(l.user_id) AS total_likes
                FROM posts p
                LEFT JOIN likes l ON l.post_id = p.id
                GROUP BY p.author_id
            )
            SELECT u.id AS uid, u.pseudo,
                   COALESCE(f.nb_abonnes, 0) AS nb_abonnes,
                   COALESCE(l.total_likes, 0) AS total_likes,
                   COALESCE(f.nb_abonnes, 0) + COALESCE(l.total_likes, 0) AS score
            FROM users u
            LEFT JOIN fol f ON f.uid = u.id
            LEFT JOIN lks l ON l.uid = u.id
            ORDER BY score DESC, u.id ASC
            LIMIT 10
        """,
        "sql_params": (),
        "cypher": """
            MATCH (u:User)
            WITH u, COUNT { (u)<-[:FOLLOWS]-() } AS nb_abonnes
            OPTIONAL MATCH (u)-[:WROTE]->(p:Post)
            WITH u, nb_abonnes, COALESCE(SUM(p.likes_count), 0) AS total_likes
            RETURN u.id AS uid, u.pseudo AS pseudo, nb_abonnes, total_likes, (nb_abonnes + total_likes) AS score
            ORDER BY score DESC, uid ASC
            LIMIT 10
        """,
        "cypher_params": {},
    },
    {
        "code": "Q2_var",
        "nom": "Var Q2 : Top 10 influence pondérée (3*ab + 2*likes + posts)",
        "sql": """
            WITH fol AS (
                SELECT followee_id AS uid, COUNT(*) AS nb_abonnes
                FROM follows GROUP BY followee_id
            ),
            pst AS (
                SELECT author_id AS uid, COUNT(*) AS nb_posts
                FROM posts GROUP BY author_id
            ),
            lks AS (
                SELECT p.author_id AS uid, COUNT(*) AS total_likes
                FROM posts p
                JOIN likes l ON l.post_id = p.id
                GROUP BY p.author_id
            )
            SELECT u.id AS uid, u.pseudo,
                   COALESCE(f.nb_abonnes, 0) AS nb_abonnes,
                   COALESCE(l.total_likes, 0) AS total_likes,
                   COALESCE(p.nb_posts, 0) AS nb_posts,
                   3 * COALESCE(f.nb_abonnes, 0) + 2 * COALESCE(l.total_likes, 0) + COALESCE(p.nb_posts, 0) AS score
            FROM users u
            LEFT JOIN fol f ON f.uid = u.id
            LEFT JOIN lks l ON l.uid = u.id
            LEFT JOIN pst p ON p.uid = u.id
            ORDER BY score DESC, u.id ASC
            LIMIT 10
        """,
        "sql_params": (),
        "cypher": """
            MATCH (u:User)
            WITH u, COUNT { (u)<-[:FOLLOWS]-() } AS nb_abonnes
            OPTIONAL MATCH (u)-[:WROTE]->(p:Post)
            WITH u, nb_abonnes, COUNT(p) AS nb_posts, COALESCE(SUM(p.likes_count), 0) AS total_likes
            RETURN u.id AS uid, u.pseudo AS pseudo, nb_abonnes, total_likes, nb_posts,
                   (3 * nb_abonnes + 2 * total_likes + nb_posts) AS score
            ORDER BY score DESC, uid ASC
            LIMIT 10
        """,
        "cypher_params": {},
    },
    {
        "code": "Q3",
        "nom": f"Plus court chemin FOLLOWS ({A} -> {B}, prof. max 6)",
        "sql": """
            WITH RECURSIVE reach(uid, depth) AS (
                SELECT ?, 0
                UNION
                SELECT f.followee_id, r.depth + 1
                FROM reach r
                JOIN follows f ON f.follower_id = r.uid
                WHERE r.depth < 6
            )
            SELECT MIN(depth) AS longueur FROM reach WHERE uid = ?
        """,
        "sql_params": (A, B),
        "cypher": """
            MATCH (a:User {id: $a}), (b:User {id: $b})
            OPTIONAL MATCH p = shortestPath((a)-[:FOLLOWS*1..6]->(b))
            RETURN length(p) AS longueur
        """,
        "cypher_params": {"a": A, "b": B},
    },
    {
        "code": "Q3_var",
        "nom": f"Var Q3 : Chemin mixte FOLLOWS|LIKED|WROTE ({A} <-> {B}, max 4)",
        "sql": """
            WITH RECURSIVE
            edges(src, dst) AS (
                SELECT 'U' || follower_id, 'U' || followee_id FROM follows
                UNION ALL
                SELECT 'U' || followee_id, 'U' || follower_id FROM follows
                UNION ALL
                SELECT 'U' || user_id, 'P' || post_id FROM likes
                UNION ALL
                SELECT 'P' || post_id, 'U' || user_id FROM likes
                UNION ALL
                SELECT 'U' || author_id, 'P' || id FROM posts
                UNION ALL
                SELECT 'P' || id, 'U' || author_id FROM posts
            ),
            reach(node, depth) AS (
                SELECT ?, 0
                UNION
                SELECT e.dst, r.depth + 1
                FROM reach r
                JOIN edges e ON e.src = r.node
                WHERE r.depth < 4
            )
            SELECT MIN(depth) AS longueur FROM reach WHERE node = ?
        """,
        "sql_params": (f"U{A}", f"U{B}"),
        "cypher": """
            MATCH (a:User {id: $a}), (b:User {id: $b})
            OPTIONAL MATCH p = shortestPath((a)-[:FOLLOWS|LIKED|WROTE*1..4]-(b))
            RETURN length(p) AS longueur
        """,
        "cypher_params": {"a": A, "b": B},
    },
    {
        "code": "Q4",
        "nom": "Top 10 comptes par nombre d'abonnés",
        "sql": """
            SELECT u.id AS uid, u.pseudo, COUNT(f.follower_id) AS nb_abonnes
            FROM users u
            LEFT JOIN follows f ON f.followee_id = u.id
            GROUP BY u.id, u.pseudo
            ORDER BY nb_abonnes DESC, u.id ASC
            LIMIT 10
        """,
        "sql_params": (),
        "cypher": """
            MATCH (u:User)
            RETURN u.id AS uid, u.pseudo AS pseudo, COUNT { (u)<-[:FOLLOWS]-() } AS nb_abonnes
            ORDER BY nb_abonnes DESC, uid ASC
            LIMIT 10
        """,
        "cypher_params": {},
    },
    {
        "code": "Q10",
        "nom": f"Top 10 posts populaires (likes >= {SEUIL_Q10}) des amis d'amis de U={U}",
        "sql": """
            WITH fof AS (
                SELECT DISTINCT f2.followee_id AS uid
                FROM follows f1
                JOIN follows f2 ON f1.followee_id = f2.follower_id
                WHERE f1.follower_id = ?
                  AND f2.followee_id != ?
                  AND f2.followee_id NOT IN (SELECT followee_id FROM follows WHERE follower_id = ?)
            )
            SELECT p.id AS post_id, p.author_id, u.pseudo, COUNT(l.user_id) AS nb_likes
            FROM fof
            JOIN posts p ON p.author_id = fof.uid
            JOIN users u ON u.id = p.author_id
            JOIN likes l ON l.post_id = p.id
            GROUP BY p.id, p.author_id, u.pseudo
            HAVING COUNT(l.user_id) >= ?
            ORDER BY nb_likes DESC, p.id ASC
            LIMIT 10
        """,
        "sql_params": (U, U, U, SEUIL_Q10),
        "cypher": """
            MATCH (u:User {id: $uid})-[:FOLLOWS]->(:User)-[:FOLLOWS]->(ami2:User)
            WHERE ami2.id <> $uid AND NOT (u)-[:FOLLOWS]->(ami2)
            WITH DISTINCT ami2
            MATCH (ami2)-[:WROTE]->(p:Post)
            WHERE p.likes_count >= $seuil
            RETURN p.id AS post_id, ami2.id AS author_id, ami2.pseudo AS pseudo, p.likes_count AS nb_likes
            ORDER BY nb_likes DESC, post_id ASC
            LIMIT 10
        """,
        "cypher_params": {"uid": U, "seuil": SEUIL_Q10},
    },
]


def main():
    con_raw = sqlite3.connect(f"file:{RAW_DB}?mode=ro", uri=True)
    con_idx = sqlite3.connect(f"file:{IDX_DB}?mode=ro", uri=True)
    driver = GraphDatabase.driver(NEO4J_URI, auth=NEO4J_AUTH)

    bilan = []
    print(f"=== BENCHMARK GRAPHE (1 chauffe + {N_RUNS} exécutions, médiane en ms) ===\n")
    header = f"{'Code':<8} | {'SQL brut':>10} | {'SQL idx':>10} | {'Neo4j':>10} | {'Gain brut':>10} | {'Gain idx':>9} | {'Equiv.':>6} | Aperçu"
    print(header)
    print("-" * len(header) + "-" * 25)

    try:
        with driver.session() as session:
            for req in REQUETES:
                res_raw, med_raw, moy_raw = mesurer(
                    lambda r=req: run_sql(con_raw, r["sql"], r["sql_params"])
                )
                res_idx, med_idx, moy_idx = mesurer(
                    lambda r=req: run_sql(con_idx, r["sql"], r["sql_params"])
                )
                res_neo, med_neo, moy_neo = mesurer(
                    lambda r=req: run_cypher(session, r["cypher"], r["cypher_params"])
                )

                equiv = (res_raw == res_idx == res_neo)
                gain_brut = med_raw / med_neo if med_neo > 0 else 0
                gain_idx = med_idx / med_neo if med_neo > 0 else 0

                apercu = f"{len(res_neo)} lignes, top1={res_neo[0] if res_neo else None}"
                print(
                    f"{req['code']:<8} | {med_raw:>8.2f}ms | {med_idx:>8.2f}ms | {med_neo:>8.2f}ms | "
                    f"{gain_brut:>8.1f}x | {gain_idx:>7.1f}x | {'OK' if equiv else 'DIFF!':>6} | {apercu}"
                )

                bilan.append({
                    "code": req["code"],
                    "nom": req["nom"],
                    "sqlite_brut_med_ms": round(med_raw, 3),
                    "sqlite_brut_moy_ms": round(moy_raw, 3),
                    "sqlite_idx_med_ms": round(med_idx, 3),
                    "sqlite_idx_moy_ms": round(moy_idx, 3),
                    "neo4j_med_ms": round(med_neo, 3),
                    "neo4j_moy_ms": round(moy_neo, 3),
                    "gain_vs_brut": round(gain_brut, 2),
                    "gain_vs_idx": round(gain_idx, 2),
                    "equivalent": equiv,
                    "nb_lignes": len(res_neo),
                    "top3": [list(row) for row in res_neo[:3]],
                })

        with open("bench_graphe_results.json", "w", encoding="utf-8") as f:
            json.dump(bilan, f, ensure_ascii=False, indent=2)
        print("\nRésultats sauvegardés dans bench_graphe_results.json.")
    finally:
        con_raw.close()
        con_idx.close()
        driver.close()


if __name__ == "__main__":
    main()