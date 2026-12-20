import json
import sqlite3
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
A, B = 1, 751
SEUIL_Q10 = 6
DATE_30J_SQL = "2026-09-21 00:00:00"
DATE_30J_DT = datetime(2026, 9, 21, 0, 0, 0)


def explain_sqlite(con, sql, params=()):
    return [row[3] for row in con.execute(f"EXPLAIN QUERY PLAN {sql}", params).fetchall()]


def total_db_hits(plan):
    if not plan:
        return 0
    hits = plan.get("dbHits", 0) if isinstance(plan, dict) else getattr(plan, "db_hits", 0)
    children = plan.get("children", []) if isinstance(plan, dict) else getattr(plan, "children", [])
    return (hits or 0) + sum(total_db_hits(c) for c in children)


def liste_operateurs(plan, acc=None):
    if acc is None:
        acc = []
    if not plan:
        return acc
    op = plan.get("operatorType", "") if isinstance(plan, dict) else getattr(plan, "operator_type", "")
    hits = plan.get("dbHits", 0) if isinstance(plan, dict) else getattr(plan, "db_hits", 0)
    rows = plan.get("rows", 0) if isinstance(plan, dict) else getattr(plan, "rows", 0)
    acc.append(f"{op} (dbHits={hits}, rows={rows})")
    children = plan.get("children", []) if isinstance(plan, dict) else getattr(plan, "children", [])
    for c in children:
        liste_operateurs(c, acc)
    return acc


def extraire_mongo_stats(exp):
    """Extrait stages, indexName, docs/keys examinés et temps serveur depuis explain(executionStats)."""
    stats_obj = None
    stages = []
    indexes = []

    def parcourir(obj):
        nonlocal stats_obj
        if isinstance(obj, dict):
            if "executionStats" in obj and stats_obj is None:
                stats_obj = obj["executionStats"]
            if "stage" in obj and isinstance(obj["stage"], str):
                stages.append(obj["stage"])
            if "indexName" in obj and isinstance(obj["indexName"], str):
                indexes.append(obj["indexName"])
            for v in obj.values():
                parcourir(v)
        elif isinstance(obj, list):
            for item in obj:
                parcourir(item)

    parcourir(exp)
    if not stats_obj:
        return {"erreur": "executionStats introuvable"}
    return {
        "executionTimeMillis": stats_obj.get("executionTimeMillis"),
        "nReturned": stats_obj.get("nReturned"),
        "totalKeysExamined": stats_obj.get("totalKeysExamined"),
        "totalDocsExamined": stats_obj.get("totalDocsExamined"),
        "stages": list(dict.fromkeys(stages)),
        "indexes": list(dict.fromkeys(indexes)),
    }


def main():
    con_raw = sqlite3.connect(f"file:{RAW_DB}?mode=ro", uri=True)
    con_idx = sqlite3.connect(f"file:{IDX_DB}?mode=ro", uri=True)
    mongo_client = MongoClient(MONGO_URI)
    db = mongo_client[MONGO_DB]
    driver = GraphDatabase.driver(NEO4J_URI, auth=NEO4J_AUTH)

    sortie = {"sqlite": {}, "neo4j": {}, "mongodb": {}}

    try:
        # ---------------------------------------------------------------------
        # 1. SQLITE : EXPLAIN QUERY PLAN (brut vs indexé)
        # ---------------------------------------------------------------------
        print("=== 1. SQLITE : EXPLAIN QUERY PLAN (brut vs indexé) ===")
        sql_tests = {
            "Q2": ("""
                WITH fol AS (SELECT followee_id AS uid, COUNT(*) AS nb_abonnes FROM follows GROUP BY followee_id),
                     lks AS (SELECT p.author_id AS uid, COUNT(l.user_id) AS total_likes
                             FROM posts p LEFT JOIN likes l ON l.post_id = p.id GROUP BY p.author_id)
                SELECT u.id, COALESCE(f.nb_abonnes,0)+COALESCE(l.total_likes,0) AS score
                FROM users u LEFT JOIN fol f ON f.uid=u.id LEFT JOIN lks l ON l.uid=u.id
                ORDER BY score DESC, u.id ASC LIMIT 10
            """, ()),
            "Q3": ("""
                WITH RECURSIVE reach(uid, depth) AS (
                    SELECT ?, 0 UNION
                    SELECT f.followee_id, r.depth + 1 FROM reach r
                    JOIN follows f ON f.follower_id = r.uid WHERE r.depth < 6
                ) SELECT MIN(depth) FROM reach WHERE uid = ?
            """, (A, B)),
            "Q4": ("""
                SELECT u.id, u.pseudo, COUNT(f.follower_id) AS nb
                FROM users u LEFT JOIN follows f ON f.followee_id = u.id
                GROUP BY u.id, u.pseudo ORDER BY nb DESC, u.id ASC LIMIT 10
            """, ()),
            "Q5": ("""
                SELECT p.id, p.title, p.created_at, u.id, u.pseudo
                FROM follows f JOIN posts p ON p.author_id = f.followee_id
                JOIN users u ON u.id = p.author_id
                WHERE f.follower_id = ? ORDER BY p.created_at DESC, p.id ASC
            """, (U,)),
            "Q8_propre": ("""
                SELECT c.user_id, u.pseudo, COUNT(*) AS nb
                FROM comments c JOIN users u ON u.id = c.user_id
                WHERE c.content IS NOT NULL AND TRIM(c.content) != ''
                GROUP BY c.user_id, u.pseudo ORDER BY nb DESC, c.user_id ASC LIMIT 10
            """, ()),
            "Q10": ("""
                WITH fof AS (
                    SELECT DISTINCT f2.followee_id AS uid FROM follows f1
                    JOIN follows f2 ON f1.followee_id = f2.follower_id
                    WHERE f1.follower_id = ? AND f2.followee_id != ?
                      AND f2.followee_id NOT IN (SELECT followee_id FROM follows WHERE follower_id = ?)
                )
                SELECT p.id, COUNT(l.user_id) AS nb FROM fof
                JOIN posts p ON p.author_id = fof.uid
                JOIN likes l ON l.post_id = p.id
                GROUP BY p.id HAVING COUNT(l.user_id) >= ? ORDER BY nb DESC, p.id ASC LIMIT 10
            """, (U, U, U, SEUIL_Q10)),
        }
        for code, (sql, params) in sql_tests.items():
            p_raw = explain_sqlite(con_raw, sql, params)
            p_idx = explain_sqlite(con_idx, sql, params)
            sortie["sqlite"][code] = {"brut": p_raw, "indexe": p_idx}
            print(f"\n[{code}]")
            print("  BRUT   :", " | ".join(p_raw))
            print("  INDEXE :", " | ".join(p_idx))

        # ---------------------------------------------------------------------
        # 2. NEO4J : PROFILE (temps serveur pur + db_hits + opérateurs)
        # ---------------------------------------------------------------------
        print("\n=== 2. NEO4J : PROFILE (temps serveur pur & dbHits) ===")
        neo_tests = {
            "Q1": ("""
                MATCH (u:User {id: $uid})-[:FOLLOWS]->(ami:User)-[:FOLLOWS]->(reco:User)
                WHERE reco.id <> $uid AND NOT (u)-[:FOLLOWS]->(reco)
                RETURN reco.id, reco.pseudo, reco.city, COUNT(DISTINCT ami) AS nb_communs
                ORDER BY nb_communs DESC, reco.id ASC
            """, {"uid": U}),
            "Q3": ("""
                MATCH (a:User {id: $a}), (b:User {id: $b})
                OPTIONAL MATCH p = shortestPath((a)-[:FOLLOWS*1..6]->(b))
                RETURN length(p) AS longueur
            """, {"a": A, "b": B}),
            "Q3_var": ("""
                MATCH (a:User {id: $a}), (b:User {id: $b})
                OPTIONAL MATCH p = shortestPath((a)-[:FOLLOWS|LIKED|WROTE*1..4]-(b))
                RETURN length(p) AS longueur
            """, {"a": A, "b": B}),
            "Q4": ("""
                MATCH (u:User)
                RETURN u.id, u.pseudo, COUNT { (u)<-[:FOLLOWS]-() } AS nb
                ORDER BY nb DESC, u.id ASC LIMIT 10
            """, {}),
            "Q10": ("""
                MATCH (u:User {id: $uid})-[:FOLLOWS]->(:User)-[:FOLLOWS]->(ami2:User)
                WHERE ami2.id <> $uid AND NOT (u)-[:FOLLOWS]->(ami2)
                WITH DISTINCT ami2
                MATCH (ami2)-[:WROTE]->(p:Post) WHERE p.likes_count >= $seuil
                RETURN p.id, ami2.id, ami2.pseudo, p.likes_count AS nb
                ORDER BY nb DESC, p.id ASC LIMIT 10
            """, {"uid": U, "seuil": SEUIL_Q10}),
        }
        with driver.session() as session:
            followed_ids = [
                r["id"]
                for r in session.run(
                    "MATCH (:User {id: $uid})-[:FOLLOWS]->(a:User) RETURN a.id AS id", uid=U
                )
            ]
            for code, (cypher, params) in neo_tests.items():
                # 1 chauffe avant PROFILE pour que le cache de plan soit chaud
                list(session.run(cypher, **params))
                res = session.run("PROFILE " + cypher, **params)
                _ = list(res)
                summary = res.consume()
                t_srv = (summary.result_available_after or 0) + (summary.result_consumed_after or 0)
                hits = total_db_hits(summary.profile)
                ops = liste_operateurs(summary.profile)
                sortie["neo4j"][code] = {
                    "server_time_ms": t_srv,
                    "total_db_hits": hits,
                    "operators": ops,
                }
                print(f"\n[{code}] server_time={t_srv} ms | total_db_hits={hits}")
                for op in ops[:6]:
                    print(f"  - {op}")

        # ---------------------------------------------------------------------
        # 3. MONGODB : explain("executionStats")
        # ---------------------------------------------------------------------
        print("\n=== 3. MONGODB : explain('executionStats') ===")
        mongo_tests = {
            "Q5_find": {"find": "posts", "filter": {"author.id": {"$in": followed_ids}}, "sort": {"created_at": -1, "_id": 1}},
            "Q6": {"aggregate": "posts", "pipeline": [{"$unwind": "$tags"}, {"$group": {"_id": "$tags", "nb": {"$sum": 1}}}, {"$sort": {"nb": -1, "_id": 1}}], "cursor": {}},
            "Q6_var_30j": {"aggregate": "posts", "pipeline": [{"$match": {"created_at": {"$gte": DATE_30J_DT}}}, {"$unwind": "$tags"}, {"$group": {"_id": "$tags", "nb": {"$sum": 1}}}, {"$sort": {"nb": -1, "_id": 1}}, {"$limit": 10}], "cursor": {}},
            "Q7": {"aggregate": "likes", "pipeline": [{"$group": {"_id": {"$dateToString": {"format": "%Y-%m", "date": "$created_at"}}, "nb": {"$sum": 1}}}, {"$sort": {"_id": 1}}], "cursor": {}},
            "Q8_propre": {"aggregate": "posts", "pipeline": [{"$unwind": "$comments"}, {"$match": {"comments.is_empty": False}}, {"$group": {"_id": {"uid": "$comments.user_id", "pseudo": "$comments.user_pseudo"}, "nb": {"$sum": 1}}}, {"$sort": {"nb": -1, "_id.uid": 1}}, {"$limit": 10}], "cursor": {}},
            "Q9": {"aggregate": "posts", "pipeline": [{"$group": {"_id": None, "p_null": {"$sum": {"$cond": [{"$in": ["title_null", "$anomalies"]}, 1, 0]}}}}], "cursor": {}},
        }
        for code, cmd in mongo_tests.items():
            exp = db.command("explain", cmd, verbosity="executionStats")
            st = extraire_mongo_stats(exp)
            sortie["mongodb"][code] = st
            print(f"[{code:<10}] time={st.get('executionTimeMillis')}ms | docs={st.get('totalDocsExamined')} | keys={st.get('totalKeysExamined')} | stages={st.get('stages')} | idx={st.get('indexes')}")

        with open("plans_execution_results.json", "w", encoding="utf-8") as f:
            json.dump(sortie, f, ensure_ascii=False, indent=2)
        print("\nPlans sauvegardés dans plans_execution_results.json.")
    finally:
        con_raw.close()
        con_idx.close()
        mongo_client.close()
        driver.close()


if __name__ == "__main__":
    main()