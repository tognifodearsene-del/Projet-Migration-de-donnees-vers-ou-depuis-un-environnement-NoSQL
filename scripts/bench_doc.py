import json
import sqlite3
import statistics
import time
from datetime import datetime
from pymongo import MongoClient
from neo4j import GraphDatabase

RAW_DB = "linkit_source.db"
IDX_DB = "linkit_source_indexed.db"
MONGO_URI = "mongodb://localhost:27017/"
MONGO_DB = "linkit"
NEO4J_URI = "bolt://localhost:7687"
NEO4J_AUTH = ("neo4j", "password")

U = 1
DATE_30J_SQL = "2026-09-21 00:00:00"
DATE_30J_DT = datetime(2026, 9, 21, 0, 0, 0)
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


# --- Fonctions de normalisation pour prouver l'équivalence stricte des résultats ---
def q5_sql(con):
    rows = con.execute(
        """
        SELECT p.id,
               CASE WHEN p.title IS NULL OR TRIM(p.title) = '' THEN NULL ELSE TRIM(p.title) END,
               substr(p.created_at, 1, 19),
               u.id, u.pseudo, u.full_name
        FROM follows f
        JOIN posts p ON p.author_id = f.followee_id
        JOIN users u ON u.id = p.author_id
        WHERE f.follower_id = ?
        ORDER BY p.created_at DESC, p.id ASC
        """,
        (U,),
    ).fetchall()
    return rows


def q5_polyglotte(session, db):
    ids = [
        r["id"]
        for r in session.run(
            "MATCH (:User {id: $uid})-[:FOLLOWS]->(a:User) RETURN a.id AS id", uid=U
        )
    ]
    return q5_mongo_avec_ids(db, ids)


def q5_mongo_avec_ids(db, ids):
    cursor = db["posts"].find(
        {"author.id": {"$in": ids}},
        {"title": 1, "created_at": 1, "author.id": 1, "author.pseudo": 1, "author.full_name": 1},
    ).sort([("created_at", -1), ("_id", 1)])
    return [
        (
            d["_id"],
            d["title"],
            d["created_at"].strftime("%Y-%m-%d %H:%M:%S") if d["created_at"] else None,
            d["author"]["id"],
            d["author"]["pseudo"],
            d["author"]["full_name"],
        )
        for d in cursor
    ]


def q6_sql(con):
    return con.execute(
        """
        SELECT t.name, COUNT(pt.post_id) AS nb_posts
        FROM tags t
        JOIN post_tags pt ON pt.tag_id = t.id
        GROUP BY t.id, t.name
        ORDER BY nb_posts DESC, t.name ASC
        """
    ).fetchall()


def q6_mongo(db):
    pipeline = [
        {"$unwind": "$tags"},
        {"$group": {"_id": "$tags", "nb_posts": {"$sum": 1}}},
        {"$sort": {"nb_posts": -1, "_id": 1}},
    ]
    return [(d["_id"], d["nb_posts"]) for d in db["posts"].aggregate(pipeline)]


def q6_var_sql(con):
    return con.execute(
        """
        SELECT t.name, COUNT(*) AS nb_posts
        FROM posts p
        JOIN post_tags pt ON pt.post_id = p.id
        JOIN tags t ON t.id = pt.tag_id
        WHERE p.created_at >= ?
        GROUP BY t.id, t.name
        ORDER BY nb_posts DESC, t.name ASC
        LIMIT 10
        """,
        (DATE_30J_SQL,),
    ).fetchall()


def q6_var_mongo(db):
    pipeline = [
        {"$match": {"created_at": {"$gte": DATE_30J_DT}}},
        {"$unwind": "$tags"},
        {"$group": {"_id": "$tags", "nb_posts": {"$sum": 1}}},
        {"$sort": {"nb_posts": -1, "_id": 1}},
        {"$limit": 10},
    ]
    return [(d["_id"], d["nb_posts"]) for d in db["posts"].aggregate(pipeline)]


def q7_sql(con):
    return con.execute(
        """
        SELECT substr(created_at, 1, 7) AS mois, COUNT(*) AS nb_likes
        FROM likes
        GROUP BY mois
        ORDER BY mois ASC
        """
    ).fetchall()


def q7_mongo(db):
    pipeline = [
        {"$group": {
            "_id": {"$dateToString": {"format": "%Y-%m", "date": "$created_at"}},
            "nb_likes": {"$sum": 1},
        }},
        {"$sort": {"_id": 1}},
    ]
    return [(d["_id"], d["nb_likes"]) for d in db["likes"].aggregate(pipeline)]


def q7_var_sql(con):
    return con.execute(
        """
        SELECT u.city, COUNT(*) AS nb_posts
        FROM posts p
        JOIN users u ON u.id = p.author_id
        WHERE u.city IS NOT NULL
        GROUP BY u.city
        ORDER BY nb_posts DESC, u.city ASC
        LIMIT 10
        """
    ).fetchall()


def q7_var_mongo(db):
    pipeline = [
        {"$match": {"author.city": {"$ne": None}}},
        {"$group": {"_id": "$author.city", "nb_posts": {"$sum": 1}}},
        {"$sort": {"nb_posts": -1, "_id": 1}},
        {"$limit": 10},
    ]
    return [(d["_id"], d["nb_posts"]) for d in db["posts"].aggregate(pipeline)]


def q8_sql(con, exclure_vides=False):
    filtre = "WHERE c.content IS NOT NULL AND TRIM(c.content) != ''" if exclure_vides else ""
    return con.execute(
        f"""
        SELECT c.user_id, u.pseudo, COUNT(*) AS nb_comments
        FROM comments c
        JOIN users u ON u.id = c.user_id
        {filtre}
        GROUP BY c.user_id, u.pseudo
        ORDER BY nb_comments DESC, c.user_id ASC
        LIMIT 10
        """
    ).fetchall()


def q8_mongo(db, exclure_vides=False):
    pipeline = [{"$unwind": "$comments"}]
    if exclure_vides:
        pipeline.append({"$match": {"comments.is_empty": False}})
    pipeline.extend([
        {"$group": {
            "_id": {"uid": "$comments.user_id", "pseudo": "$comments.user_pseudo"},
            "nb_comments": {"$sum": 1},
        }},
        {"$sort": {"nb_comments": -1, "_id.uid": 1}},
        {"$limit": 10},
    ])
    return [
        (d["_id"]["uid"], d["_id"]["pseudo"], d["nb_comments"])
        for d in db["posts"].aggregate(pipeline)
    ]


def q9_sql(con):
    p_null, p_empty, p_c_empty = con.execute(
        """
        SELECT
            SUM(CASE WHEN title IS NULL THEN 1 ELSE 0 END),
            SUM(CASE WHEN title IS NOT NULL AND TRIM(title) = '' THEN 1 ELSE 0 END),
            SUM(CASE WHEN content IS NULL OR TRIM(content) = '' THEN 1 ELSE 0 END)
        FROM posts
        """
    ).fetchone()
    c_null, c_empty = con.execute(
        """
        SELECT
            SUM(CASE WHEN content IS NULL THEN 1 ELSE 0 END),
            SUM(CASE WHEN content IS NOT NULL AND TRIM(content) = '' THEN 1 ELSE 0 END)
        FROM comments
        """
    ).fetchone()
    return {
        "posts": {
            "title_null": p_null,
            "title_empty": p_empty,
            "title_total_missing": p_null + p_empty,
            "content_empty": p_c_empty,
        },
        "comments": {
            "content_null": c_null,
            "content_empty": c_empty,
            "total_empty": c_null + c_empty,
        },
    }


def q9_mongo(db):
    pipeline = [
        {"$group": {
            "_id": None,
            "p_null": {"$sum": {"$cond": [{"$in": ["title_null", "$anomalies"]}, 1, 0]}},
            "p_empty": {"$sum": {"$cond": [{"$in": ["title_empty", "$anomalies"]}, 1, 0]}},
            "p_c_empty": {"$sum": {"$cond": [{"$eq": ["$content", None]}, 1, 0]}},
            "c_null": {"$sum": {"$size": {"$filter": {
                "input": "$comments", "as": "c", "cond": {"$eq": ["$$c.empty_type", "null"]}
            }}}},
            "c_empty": {"$sum": {"$size": {"$filter": {
                "input": "$comments", "as": "c", "cond": {"$eq": ["$$c.empty_type", "empty"]}
            }}}},
        }}
    ]
    d = next(db["posts"].aggregate(pipeline))
    return {
        "posts": {
            "title_null": d["p_null"],
            "title_empty": d["p_empty"],
            "title_total_missing": d["p_null"] + d["p_empty"],
            "content_empty": d["p_c_empty"],
        },
        "comments": {
            "content_null": d["c_null"],
            "content_empty": d["c_empty"],
            "total_empty": d["c_null"] + d["c_empty"],
        },
    }


def main():
    con_raw = sqlite3.connect(f"file:{RAW_DB}?mode=ro", uri=True)
    con_idx = sqlite3.connect(f"file:{IDX_DB}?mode=ro", uri=True)
    mongo_client = MongoClient(MONGO_URI)
    db = mongo_client[MONGO_DB]
    driver = GraphDatabase.driver(NEO4J_URI, auth=NEO4J_AUTH)

    bilan = []
    print(f"=== BENCHMARK DOCUMENT & POLYGLOTTE (1 chauffe + {N_RUNS} exécutions, médiane en ms) ===\n")
    header = f"{'Code':<13} | {'SQL brut':>10} | {'SQL idx':>10} | {'NoSQL':>10} | {'Gain brut':>10} | {'Gain idx':>9} | {'Equiv.':>6} | Aperçu"
    print(header)
    print("-" * len(header) + "-" * 28)

    try:
        with driver.session() as session:
            # Pré-récupérer les IDs suivis par U=1 pour mesurer aussi Q5_mongo_seul (cache session)
            followed_ids = [
                r["id"]
                for r in session.run(
                    "MATCH (:User {id: $uid})-[:FOLLOWS]->(a:User) RETURN a.id AS id", uid=U
                )
            ]

            tests = [
                ("Q5_poly", "Fil d'actu suivis U=1 (Neo4j -> MongoDB)", q5_sql, lambda: q5_polyglotte(session, db)),
                ("Q5_mgo_only", "Fil d'actu suivis U=1 (MongoDB seul, IDs en cache)", q5_sql, lambda: q5_mongo_avec_ids(db, followed_ids)),
                ("Q6", "Nombre de posts par tag (41 tags)", q6_sql, lambda: q6_mongo(db)),
                ("Q6_var_30j", "Var Q6 : Top 10 tags (30 derniers jours)", q6_var_sql, lambda: q6_var_mongo(db)),
                ("Q7", "Nombre de likes regroupés par mois", q7_sql, lambda: q7_mongo(db)),
                ("Q7_var_ville", "Var Q7 : Top 10 villes par nb de posts", q7_var_sql, lambda: q7_var_mongo(db)),
                ("Q8_brut", "Top 10 commentateurs (tous commentaires)", lambda c: q8_sql(c, False), lambda: q8_mongo(db, False)),
                ("Q8_propre", "Top 10 commentateurs (hors vides/NULL)", lambda c: q8_sql(c, True), lambda: q8_mongo(db, True)),
                ("Q9", "Anomalies de contenu structurées", q9_sql, lambda: q9_mongo(db)),
            ]

            q8_comparatif = {}
            q9_rapport = None

            for code, nom, fn_sql, fn_nosql in tests:
                res_raw, med_raw, moy_raw = mesurer(lambda f=fn_sql: f(con_raw))
                res_idx, med_idx, moy_idx = mesurer(lambda f=fn_sql: f(con_idx))
                res_no, med_no, moy_no = mesurer(fn_nosql)

                equiv = (res_raw == res_idx == res_no)
                gain_brut = med_raw / med_no if med_no > 0 else 0
                gain_idx = med_idx / med_no if med_no > 0 else 0

                if isinstance(res_no, dict):
                    apercu = f"posts_sans_titre={res_no['posts']['title_total_missing']}, com_vides={res_no['comments']['total_empty']}"
                    q9_rapport = res_no
                else:
                    apercu = f"{len(res_no)} lignes, top1={res_no[0] if res_no else None}"
                    if code in ("Q8_brut", "Q8_propre"):
                        q8_comparatif[code] = res_no[:5]

                print(
                    f"{code:<13} | {med_raw:>8.2f}ms | {med_idx:>8.2f}ms | {med_no:>8.2f}ms | "
                    f"{gain_brut:>8.1f}x | {gain_idx:>7.1f}x | {'OK' if equiv else 'DIFF!':>6} | {apercu}"
                )

                bilan.append({
                    "code": code,
                    "nom": nom,
                    "sqlite_brut_med_ms": round(med_raw, 3),
                    "sqlite_brut_moy_ms": round(moy_raw, 3),
                    "sqlite_idx_med_ms": round(med_idx, 3),
                    "sqlite_idx_moy_ms": round(moy_idx, 3),
                    "nosql_med_ms": round(med_no, 3),
                    "nosql_moy_ms": round(moy_no, 3),
                    "gain_vs_brut": round(gain_brut, 2),
                    "gain_vs_idx": round(gain_idx, 2),
                    "equivalent": equiv,
                    "detail": res_no if isinstance(res_no, dict) else [list(x) for x in res_no[:5]],
                })

            print("\n=== Q8 : Impact de l'exclusion des commentaires vides/NULL (Top 5) ===")
            print("Avec vides/NULL (Q8_brut)   :", q8_comparatif.get("Q8_brut"))
            print("Sans vides/NULL (Q8_propre) :", q8_comparatif.get("Q8_propre"))

            print("\n=== Q9 : Rapport structuré des anomalies de contenu ===")
            print(json.dumps(q9_rapport, indent=2, ensure_ascii=False))

        with open("bench_doc_results.json", "w", encoding="utf-8") as f:
            json.dump(bilan, f, ensure_ascii=False, indent=2)
        print("\nRésultats sauvegardés dans bench_doc_results.json.")
    finally:
        con_raw.close()
        con_idx.close()
        mongo_client.close()
        driver.close()


if __name__ == "__main__":
    main()