import random
import sqlite3
from pymongo import MongoClient
from neo4j import GraphDatabase
from etl_utils import init_logger, nettoyer_texte

SQLITE_DB = "linkit_source.db"
MONGO_URI = "mongodb://localhost:27017/"
MONGO_DB = "linkit"
NEO4J_URI = "bolt://localhost:7687"
NEO4J_AUTH = ("neo4j", "password")

logger = init_logger()
resultats = []


def check(categorie, nom, ok, detail=""):
    statut = "PASS" if ok else "FAIL"
    resultats.append((categorie, nom, ok, detail))
    msg = f"[{statut}] ({categorie}) {nom} -> {detail}"
    if ok:
        logger.info(msg)
    else:
        logger.error(msg)


def main():
    con = sqlite3.connect(SQLITE_DB)
    cur = con.cursor()
    mongo_client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    db = mongo_client[MONGO_DB]
    driver = GraphDatabase.driver(NEO4J_URI, auth=NEO4J_AUTH)

    try:
        logger.info("============================================================")
        logger.info("=== VALIDATION DE LA MIGRATION (SQLite vs MongoDB vs Neo4j) ===")
        logger.info("============================================================")

        with driver.session() as session:
            # ========================================================
            # 1. COMPLÉTUDE (Volumétrie 3 bases)
            # ========================================================
            sql_users = cur.execute("SELECT COUNT(*) FROM users").fetchone()[0]
            mgo_users = db["users"].count_documents({})
            neo_users = session.run("MATCH (u:User) RETURN count(u) AS c").single()["c"]
            check("Complétude", "Users", sql_users == mgo_users == neo_users,
                  f"SQLite={sql_users} | Mongo={mgo_users} | Neo4j={neo_users}")

            sql_posts = cur.execute("SELECT COUNT(*) FROM posts").fetchone()[0]
            mgo_posts = db["posts"].count_documents({})
            neo_posts = session.run("MATCH (p:Post) RETURN count(p) AS c").single()["c"]
            neo_wrote = session.run("MATCH ()-[r:WROTE]->() RETURN count(r) AS c").single()["c"]
            check("Complétude", "Posts & [:WROTE]", sql_posts == mgo_posts == neo_posts == neo_wrote,
                  f"SQLite={sql_posts} | Mongo={mgo_posts} | Neo4j Post={neo_posts} | WROTE={neo_wrote}")

            sql_coms = cur.execute("SELECT COUNT(*) FROM comments").fetchone()[0]
            mgo_coms = list(db["posts"].aggregate([
                {"$group": {"_id": None, "total": {"$sum": "$comments_count"}}}
            ]))[0]["total"]
            mgo_coms_unwind = list(db["posts"].aggregate([
                {"$unwind": "$comments"}, {"$count": "total"}
            ]))[0]["total"]
            check("Complétude", "Commentaires imbriqués", sql_coms == mgo_coms == mgo_coms_unwind,
                  f"SQLite={sql_coms} | Mongo sum={mgo_coms} | Mongo unwind={mgo_coms_unwind}")

            sql_pt = cur.execute("SELECT COUNT(*) FROM post_tags").fetchone()[0]
            mgo_pt = list(db["posts"].aggregate([
                {"$project": {"n": {"$size": "$tags"}}},
                {"$group": {"_id": None, "total": {"$sum": "$n"}}}
            ]))[0]["total"]
            check("Complétude", "Associations post_tags", sql_pt == mgo_pt,
                  f"SQLite={sql_pt} | Mongo={mgo_pt}")

            sql_likes = cur.execute("SELECT COUNT(*) FROM likes").fetchone()[0]
            mgo_likes = db["likes"].count_documents({})
            mgo_likes_sum = list(db["posts"].aggregate([
                {"$group": {"_id": None, "total": {"$sum": "$likes_count"}}}
            ]))[0]["total"]
            neo_likes = session.run("MATCH ()-[r:LIKED]->() RETURN count(r) AS c").single()["c"]
            neo_likes_sum = session.run("MATCH (p:Post) RETURN sum(p.likes_count) AS s").single()["s"]
            check("Complétude", "Likes (5 sources croisées)",
                  sql_likes == mgo_likes == mgo_likes_sum == neo_likes == neo_likes_sum,
                  f"SQL={sql_likes} | Mgo coll={mgo_likes} | Mgo sum={mgo_likes_sum} | Neo rel={neo_likes} | Neo sum={neo_likes_sum}")

            sql_fol = cur.execute("SELECT COUNT(*) FROM follows").fetchone()[0]
            neo_fol = session.run("MATCH ()-[r:FOLLOWS]->() RETURN count(r) AS c").single()["c"]
            check("Complétude", "Follows", sql_fol == neo_fol,
                  f"SQLite={sql_fol} | Neo4j={neo_fol}")

            sql_msg = cur.execute("SELECT COUNT(*) FROM messages").fetchone()[0]
            mgo_msg = db["messages"].count_documents({})
            check("Complétude", "Messages", sql_msg == mgo_msg,
                  f"SQLite={sql_msg} | Mongo={mgo_msg}")

            # ========================================================
            # 2. INTÉGRITÉ (Index, contraintes, orphelins, boucles)
            # ========================================================
            mgo_idx_counts = {c: len(db[c].index_information()) for c in ["users", "posts", "likes", "messages"]}
            check("Intégrité", "Index MongoDB actifs",
                  mgo_idx_counts["users"] >= 4 and mgo_idx_counts["posts"] >= 5
                  and mgo_idx_counts["likes"] >= 3 and mgo_idx_counts["messages"] >= 3,
                  f"Nb index par collection : {mgo_idx_counts}")

            neo_constraints = session.run("SHOW CONSTRAINTS YIELD name RETURN collect(name) AS names").single()["names"]
            neo_indexes = session.run("SHOW INDEXES YIELD name RETURN collect(name) AS names").single()["names"]
            ok_neo_ddl = (
                "user_id_unique" in neo_constraints
                and "post_id_unique" in neo_constraints
                and "user_city_idx" in neo_indexes
                and "post_likes_idx" in neo_indexes
            )
            check("Intégrité", "Contraintes & index Neo4j actifs", ok_neo_ddl,
                  f"Contraintes={neo_constraints} | Index ciblés présents={ok_neo_ddl}")

            auto_fol = session.run("MATCH (u:User)-[:FOLLOWS]->(u) RETURN count(*) AS c").single()["c"]
            check("Intégrité", "0 auto-abonnement Neo4j", auto_fol == 0, f"Trouvés={auto_fol}")

            orphan_posts = session.run(
                "MATCH (p:Post) WHERE NOT ()-[:WROTE]->(p) RETURN count(p) AS c"
            ).single()["c"]
            check("Intégrité", "0 Post orphelin sans [:WROTE]", orphan_posts == 0, f"Trouvés={orphan_posts}")

            # ========================================================
            # 3. COHÉRENCE MÉTIER, ANOMALIES & SONDAGE CROISÉ
            # ========================================================
            sql_no_title = cur.execute(
                "SELECT COUNT(*) FROM posts WHERE title IS NULL OR TRIM(title) = ''"
            ).fetchone()[0]
            mgo_no_title = db["posts"].count_documents({"title": None})
            check("Cohérence", "Posts sans titre (NULL ou vide)", sql_no_title == mgo_no_title,
                  f"SQLite={sql_no_title} | Mongo(title=null)={mgo_no_title}")

            sql_empty_com = cur.execute(
                "SELECT COUNT(*) FROM comments WHERE content IS NULL OR TRIM(content) = ''"
            ).fetchone()[0]
            mgo_empty_com = list(db["posts"].aggregate([
                {"$unwind": "$comments"},
                {"$match": {"comments.is_empty": True}},
                {"$count": "total"}
            ]))[0]["total"]
            check("Cohérence", "Commentaires vides/NULL", sql_empty_com == mgo_empty_com,
                  f"SQLite={sql_empty_com} | Mongo(is_empty=true)={mgo_empty_com}")

            sql_like_anom = cur.execute(
                "SELECT COUNT(*) FROM likes l JOIN posts p ON l.post_id=p.id WHERE l.created_at < p.created_at"
            ).fetchone()[0]
            mgo_like_anom = db["likes"].count_documents({"date_anomaly": True})
            neo_like_anom = session.run(
                "MATCH ()-[r:LIKED {date_anomaly: true}]->() RETURN count(r) AS c"
            ).single()["c"]
            check("Cohérence", "Anomalies date sur likes (3 bases)",
                  sql_like_anom == mgo_like_anom == neo_like_anom,
                  f"SQLite={sql_like_anom} | Mongo={mgo_like_anom} | Neo4j={neo_like_anom}")

            sql_fol_anom = cur.execute("""
                SELECT COUNT(*) FROM follows f
                JOIN users u1 ON f.follower_id=u1.id
                JOIN users u2 ON f.followee_id=u2.id
                WHERE f.created_at < u1.created_at OR f.created_at < u2.created_at
            """).fetchone()[0]
            neo_fol_anom = session.run(
                "MATCH ()-[r:FOLLOWS {date_anomaly: true}]->() RETURN count(r) AS c"
            ).single()["c"]
            check("Cohérence", "Anomalies date sur follows", sql_fol_anom == neo_fol_anom,
                  f"SQLite={sql_fol_anom} | Neo4j={neo_fol_anom}")

            # Top 5 posts les plus likés (ordre déterministe : likes DESC, id ASC)
            sql_top_posts = cur.execute("""
                SELECT post_id, COUNT(*) AS nb FROM likes
                GROUP BY post_id ORDER BY nb DESC, post_id ASC LIMIT 5
            """).fetchall()
            mgo_top_posts = [
                (d["_id"], d["likes_count"])
                for d in db["posts"].find({}, {"likes_count": 1}).sort([("likes_count", -1), ("_id", 1)]).limit(5)
            ]
            neo_top_posts = [
                (r["id"], r["nb"])
                for r in session.run(
                    "MATCH (p:Post) RETURN p.id AS id, p.likes_count AS nb ORDER BY nb DESC, id ASC LIMIT 5"
                )
            ]
            check("Cohérence", "Top 5 posts les plus likés (3 bases)",
                  sql_top_posts == mgo_top_posts == neo_top_posts,
                  f"Top5={sql_top_posts}")

            # Top 5 comptes les plus suivis (ordre déterministe : abonnés DESC, id ASC)
            sql_top_users = cur.execute("""
                SELECT followee_id, COUNT(*) AS nb FROM follows
                GROUP BY followee_id ORDER BY nb DESC, followee_id ASC LIMIT 5
            """).fetchall()
            neo_top_users = [
                (r["id"], r["nb"])
                for r in session.run("""
                    MATCH (u:User)
                    OPTIONAL MATCH (f)-[:FOLLOWS]->(u)
                    WITH u.id AS id, count(f) AS nb
                    RETURN id, nb ORDER BY nb DESC, id ASC LIMIT 5
                """)
            ]
            check("Cohérence", "Top 5 comptes les plus suivis (SQLite vs Neo4j)",
                  sql_top_users == neo_top_users,
                  f"Top5={sql_top_users}")

            # Sondage aléatoire reproductible sur 20 utilisateurs et 20 posts
            random.seed(42)
            sample_uids = random.sample(range(1, sql_users + 1), 20)
            ecarts_users = 0
            for uid in sample_uids:
                su = cur.execute("SELECT pseudo, city FROM users WHERE id = ?", (uid,)).fetchone()
                sfol = cur.execute("SELECT COUNT(*) FROM follows WHERE followee_id = ?", (uid,)).fetchone()[0]
                mu = db["users"].find_one({"_id": uid}, {"pseudo": 1, "city": 1})
                nu = session.run(
                    "MATCH (u:User {id: $id}) OPTIONAL MATCH (f)-[:FOLLOWS]->(u) "
                    "RETURN u.pseudo AS pseudo, u.city AS city, count(f) AS nb",
                    id=uid
                ).single()
                if not (mu["pseudo"] == su[0] == nu["pseudo"] and mu["city"] == su[1] == nu["city"] and sfol == nu["nb"]):
                    ecarts_users += 1
            check("Cohérence", "Sondage aléatoire 20 utilisateurs (3 bases)",
                  ecarts_users == 0, f"Écarts détectés={ecarts_users}/20")

            sample_pids = random.sample(range(1, sql_posts + 1), 20)
            ecarts_posts = 0
            for pid in sample_pids:
                sp = cur.execute("SELECT author_id, title FROM posts WHERE id = ?", (pid,)).fetchone()
                slik = cur.execute("SELECT COUNT(*) FROM likes WHERE post_id = ?", (pid,)).fetchone()[0]
                scom = cur.execute("SELECT COUNT(*) FROM comments WHERE post_id = ?", (pid,)).fetchone()[0]
                titre_norm, _, _ = nettoyer_texte(sp[1])
                mp = db["posts"].find_one({"_id": pid})
                np = session.run(
                    "MATCH (a:User)-[:WROTE]->(p:Post {id: $id}) "
                    "OPTIONAL MATCH ()-[r:LIKED]->(p) "
                    "RETURN a.id AS aid, p.likes_count AS lc, count(r) AS lrel",
                    id=pid
                ).single()
                if not (
                    mp["author"]["id"] == sp[0] == np["aid"]
                    and mp["title"] == titre_norm
                    and mp["likes_count"] == slik == np["lc"] == np["lrel"]
                    and mp["comments_count"] == scom
                ):
                    ecarts_posts += 1
            check("Cohérence", "Sondage aléatoire 20 posts (3 bases)",
                  ecarts_posts == 0, f"Écarts détectés={ecarts_posts}/20")

            # Traçabilité présente
            sql_logs = cur.execute("SELECT COUNT(*) FROM migrations_log WHERE status='SUCCESS'").fetchone()[0]
            mgo_logs = db["migrations_log"].count_documents({"status": "SUCCESS"})
            check("Traçabilité", "Journaux migrations_log renseignés",
                  sql_logs >= 2 and mgo_logs >= 2,
                  f"SQLite SUCCESS={sql_logs} | MongoDB SUCCESS={mgo_logs}")

        # --- BILAN FINAL ---
        nb_ok = sum(1 for _, _, ok, _ in resultats if ok)
        nb_tot = len(resultats)
        logger.info("============================================================")
        logger.info(f"=== BILAN VALIDATION : {nb_ok}/{nb_tot} contrôles PASS ===")
        logger.info("============================================================")
        if nb_ok != nb_tot:
            raise SystemExit(1)

    finally:
        con.close()
        mongo_client.close()
        driver.close()


if __name__ == "__main__":
    main()