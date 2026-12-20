import json
import shutil
import sqlite3
import statistics
import time
from datetime import datetime
from pymongo import MongoClient
from neo4j import GraphDatabase

MINI_RAW = "linkit_source_mini.db"
MINI_IDX = "linkit_source_mini_indexed.db"
MONGO_URI = "mongodb://localhost:27017/"
NEO4J_URI = "bolt://localhost:7687"
NEO4J_AUTH = ("neo4j", "password")

U = 1
A_MINI, B_MINI = 1, 85   # Compte périphérique (distance max = 4 dans mini, analogue à B=751 dist 5 en full)
SEUIL_Q10 = 6
DATE_30J_SQL = "2026-09-21 00:00:00"
DATE_30J_DT = datetime(2026, 9, 21, 0, 0, 0)
N_RUNS = 5


def mesurer(fn, n_runs=N_RUNS):
    res = fn()
    temps = []
    for _ in range(n_runs):
        t0 = time.perf_counter()
        res = fn()
        temps.append((time.perf_counter() - t0) * 1000.0)
    return res, statistics.median(temps)


def preparer_mini_indexed():
    shutil.copy2(MINI_RAW, MINI_IDX)
    con = sqlite3.connect(MINI_IDX)
    for sql in [
        "CREATE INDEX IF NOT EXISTS idx_follows_followee ON follows(followee_id, follower_id)",
        "CREATE INDEX IF NOT EXISTS idx_posts_author_date ON posts(author_id, created_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_posts_created ON posts(created_at)",
        "CREATE INDEX IF NOT EXISTS idx_comments_user ON comments(user_id)",
        "CREATE INDEX IF NOT EXISTS idx_comments_post ON comments(post_id)",
        "CREATE INDEX IF NOT EXISTS idx_likes_post ON likes(post_id)",
        "CREATE INDEX IF NOT EXISTS idx_likes_created ON likes(created_at)",
        "CREATE INDEX IF NOT EXISTS idx_post_tags_tag ON post_tags(tag_id, post_id)",
        "CREATE INDEX IF NOT EXISTS idx_users_city ON users(city)",
    ]:
        con.execute(sql)
    con.execute("ANALYZE")
    con.commit()
    con.close()


def main():
    # Charger les résultats 'full' déjà mesurés en 4.1 et 4.2
    with open("bench_graphe_results.json", encoding="utf-8") as f:
        full_g = {r["code"]: r for r in json.load(f)}
    with open("bench_doc_results.json", encoding="utf-8") as f:
        full_d = {r["code"]: r for r in json.load(f)}

    driver = GraphDatabase.driver(NEO4J_URI, auth=NEO4J_AUTH)
    mongo_client = MongoClient(MONGO_URI)
    db_mini = mongo_client["linkit_mini"]

    try:
        with driver.session() as session:
            nb_neo = session.run("MATCH (u:User) RETURN count(u) AS n").single()["n"]
            if nb_neo != 1000:
                print(f"ATTENTION : Neo4j contient {nb_neo} Users (attendu 1000 pour 'mini').")
                print("Lance d'abord migrate_neo4j.py (sans argument), puis relance bench_scaling.py !")
                return

            preparer_mini_indexed()
            con_raw = sqlite3.connect(f"file:{MINI_RAW}?mode=ro", uri=True)
            con_idx = sqlite3.connect(f"file:{MINI_IDX}?mode=ro", uri=True)

            followed_ids = [
                r["id"]
                for r in session.run(
                    "MATCH (:User {id: $uid})-[:FOLLOWS]->(a:User) RETURN a.id AS id", uid=U
                )
            ]

            tests = [
                (
                    "Q3", "Neo4j",
                    lambda c: c.execute("""
                        WITH RECURSIVE reach(uid, depth) AS (
                            SELECT ?, 0 UNION
                            SELECT f.followee_id, r.depth + 1 FROM reach r
                            JOIN follows f ON f.follower_id = r.uid WHERE r.depth < 6
                        ) SELECT MIN(depth) FROM reach WHERE uid = ?
                    """, (A_MINI, B_MINI)).fetchall(),
                    lambda: [tuple(r.values()) for r in session.run(
                        "MATCH (a:User {id: $a}), (b:User {id: $b}) OPTIONAL MATCH p = shortestPath((a)-[:FOLLOWS*1..6]->(b)) RETURN length(p)",
                        a=A_MINI, b=B_MINI,
                    )],
                    full_g["Q3"], "neo4j_med_ms",
                ),
                (
                    "Q3_var", "Neo4j",
                    lambda c: c.execute("""
                        WITH RECURSIVE
                        edges(src, dst) AS (
                            SELECT 'U'||follower_id, 'U'||followee_id FROM follows UNION ALL
                            SELECT 'U'||followee_id, 'U'||follower_id FROM follows UNION ALL
                            SELECT 'U'||user_id, 'P'||post_id FROM likes UNION ALL
                            SELECT 'P'||post_id, 'U'||user_id FROM likes UNION ALL
                            SELECT 'U'||author_id, 'P'||id FROM posts UNION ALL
                            SELECT 'P'||id, 'U'||author_id FROM posts
                        ),
                        reach(node, depth) AS (
                            SELECT ?, 0 UNION
                            SELECT e.dst, r.depth + 1 FROM reach r JOIN edges e ON e.src = r.node WHERE r.depth < 4
                        ) SELECT MIN(depth) FROM reach WHERE node = ?
                    """, (f"U{A_MINI}", f"U{B_MINI}")).fetchall(),
                    lambda: [tuple(r.values()) for r in session.run(
                        "MATCH (a:User {id: $a}), (b:User {id: $b}) OPTIONAL MATCH p = shortestPath((a)-[:FOLLOWS|LIKED|WROTE*1..4]-(b)) RETURN length(p)",
                        a=A_MINI, b=B_MINI,
                    )],
                    full_g["Q3_var"], "neo4j_med_ms",
                ),
                (
                    "Q4", "Neo4j",
                    lambda c: c.execute("""
                        SELECT u.id, u.pseudo, COUNT(f.follower_id) AS nb
                        FROM users u LEFT JOIN follows f ON f.followee_id = u.id
                        GROUP BY u.id, u.pseudo ORDER BY nb DESC, u.id ASC LIMIT 10
                    """).fetchall(),
                    lambda: [tuple(r.values()) for r in session.run(
                        "MATCH (u:User) RETURN u.id, u.pseudo, COUNT { (u)<-[:FOLLOWS]-() } AS nb ORDER BY nb DESC, u.id ASC LIMIT 10"
                    )],
                    full_g["Q4"], "neo4j_med_ms",
                ),
                (
                    "Q10", "Neo4j",
                    lambda c: c.execute("""
                        WITH fof AS (
                            SELECT DISTINCT f2.followee_id AS uid FROM follows f1
                            JOIN follows f2 ON f1.followee_id = f2.follower_id
                            WHERE f1.follower_id = ? AND f2.followee_id != ?
                              AND f2.followee_id NOT IN (SELECT followee_id FROM follows WHERE follower_id = ?)
                        )
                        SELECT p.id, p.author_id, u.pseudo, COUNT(l.user_id) AS nb
                        FROM fof JOIN posts p ON p.author_id = fof.uid
                        JOIN users u ON u.id = p.author_id JOIN likes l ON l.post_id = p.id
                        GROUP BY p.id, p.author_id, u.pseudo HAVING COUNT(l.user_id) >= ?
                        ORDER BY nb DESC, p.id ASC LIMIT 10
                    """, (U, U, U, SEUIL_Q10)).fetchall(),
                    lambda: [tuple(r.values()) for r in session.run("""
                        MATCH (u:User {id: $uid})-[:FOLLOWS]->(:User)-[:FOLLOWS]->(ami2:User)
                        WHERE ami2.id <> $uid AND NOT (u)-[:FOLLOWS]->(ami2)
                        WITH DISTINCT ami2 MATCH (ami2)-[:WROTE]->(p:Post) WHERE p.likes_count >= $seuil
                        RETURN p.id, ami2.id, ami2.pseudo, p.likes_count AS nb
                        ORDER BY nb DESC, p.id ASC LIMIT 10
                    """, uid=U, seuil=SEUIL_Q10)],
                    full_g["Q10"], "neo4j_med_ms",
                ),
                (
                    "Q5_mgo_only", "MongoDB",
                    lambda c: c.execute("""
                        SELECT p.id, substr(p.created_at, 1, 19), u.id, u.pseudo
                        FROM follows f JOIN posts p ON p.author_id = f.followee_id
                        JOIN users u ON u.id = p.author_id
                        WHERE f.follower_id = ? ORDER BY p.created_at DESC, p.id ASC
                    """, (U,)).fetchall(),
                    lambda: [
                        (d["_id"], d["created_at"].strftime("%Y-%m-%d %H:%M:%S"), d["author"]["id"], d["author"]["pseudo"])
                        for d in db_mini["posts"].find(
                            {"author.id": {"$in": followed_ids}},
                            {"created_at": 1, "author.id": 1, "author.pseudo": 1},
                        ).sort([("created_at", -1), ("_id", 1)])
                    ],
                    full_d["Q5_mgo_only"], "nosql_med_ms",
                ),
                (
                    "Q6_var_30j", "MongoDB",
                    lambda c: c.execute("""
                        SELECT t.name, COUNT(*) AS nb FROM posts p
                        JOIN post_tags pt ON pt.post_id = p.id JOIN tags t ON t.id = pt.tag_id
                        WHERE p.created_at >= ? GROUP BY t.id, t.name ORDER BY nb DESC, t.name ASC LIMIT 10
                    """, (DATE_30J_SQL,)).fetchall(),
                    lambda: [
                        (d["_id"], d["nb"])
                        for d in db_mini["posts"].aggregate([
                            {"$match": {"created_at": {"$gte": DATE_30J_DT}}},
                            {"$unwind": "$tags"},
                            {"$group": {"_id": "$tags", "nb": {"$sum": 1}}},
                            {"$sort": {"nb": -1, "_id": 1}},
                            {"$limit": 10},
                        ])
                    ],
                    full_d["Q6_var_30j"], "nosql_med_ms",
                ),
            ]

            print("=== MONTÉE EN CHARGE : mini (1 000 users, x1) -> full (10 000 users, x10) ===\n")
            print(f"{'Code':<12} | {'SQL brut (mini->full)':<24} | {'SQL idx (mini->full)':<24} | {'NoSQL (mini->full)':<24} | {'Gain brut (mini->full)'}")
            print("-" * 115)

            bilan = []
            for code, moteur, fn_sql, fn_no, ref_full, key_no in tests:
                r_raw, m_raw = mesurer(lambda f=fn_sql: f(con_raw))
                r_idx, m_idx = mesurer(lambda f=fn_sql: f(con_idx))
                r_no, m_no = mesurer(fn_no)
                equiv = (r_raw == r_idx == r_no)

                f_raw = ref_full["sqlite_brut_med_ms"]
                f_idx = ref_full["sqlite_idx_med_ms"]
                f_no = ref_full[key_no]

                c_raw = f_raw / m_raw if m_raw > 0 else 0
                c_idx = f_idx / m_idx if m_idx > 0 else 0
                c_no = f_no / m_no if m_no > 0 else 0
                g_mini = m_raw / m_no if m_no > 0 else 0
                g_full = f_raw / f_no if f_no > 0 else 0

                print(
                    f"{code:<12} | {m_raw:>6.2f} -> {f_raw:>7.2f} (x{c_raw:>4.1f}) | "
                    f"{m_idx:>6.2f} -> {f_idx:>7.2f} (x{c_idx:>4.1f}) | "
                    f"{m_no:>6.2f} -> {f_no:>7.2f} (x{c_no:>4.1f}) | "
                    f"x{g_mini:>4.1f} -> x{g_full:>5.1f} [{'OK' if equiv else 'DIFF'}]"
                )
                bilan.append({
                    "code": code, "moteur": moteur, "equiv_mini": equiv,
                    "mini_sql_brut_ms": round(m_raw, 3), "full_sql_brut_ms": f_raw, "croissance_sql_brut": round(c_raw, 2),
                    "mini_sql_idx_ms": round(m_idx, 3), "full_sql_idx_ms": f_idx, "croissance_sql_idx": round(c_idx, 2),
                    "mini_nosql_ms": round(m_no, 3), "full_nosql_ms": f_no, "croissance_nosql": round(c_no, 2),
                    "gain_brut_mini": round(g_mini, 2), "gain_brut_full": round(g_full, 2),
                })

            with open("bench_scaling_results.json", "w", encoding="utf-8") as f:
                json.dump(bilan, f, ensure_ascii=False, indent=2)
            print("\nSauvegardé dans bench_scaling_results.json.")
            print("IMPORTANT : Pense à relancer 'migrate_neo4j.py full' juste après pour remettre Neo4j sur la base complète !")
            con_raw.close()
            con_idx.close()
    finally:
        driver.close()
        mongo_client.close()


if __name__ == "__main__":
    main()