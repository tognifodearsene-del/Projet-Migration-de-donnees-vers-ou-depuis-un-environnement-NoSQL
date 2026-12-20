import sqlite3
import sys
import time
from neo4j import GraphDatabase
from pymongo import MongoClient
from etl_utils import init_logger, parse_date, log_migration_sqlite, log_migration_mongo

# --- CONFIGURATION : mini par défaut, ou "full" en argument ---
MODE_FULL = len(sys.argv) > 1 and sys.argv[1].lower() == "full"
SQLITE_DB = "linkit_source.db" if MODE_FULL else "linkit_source_mini.db"
MONGO_DB = "linkit" if MODE_FULL else "linkit_mini"

NEO4J_URI = "bolt://localhost:7687"
NEO4J_USER = "neo4j"
NEO4J_PASSWORD = "password"  # Même mot de passe que dans test_connexions.py
BATCH_SIZE = 5000

logger = init_logger()


def run_batches(session, cypher, rows):
    """Exécute une requête Cypher UNWIND par paquets de BATCH_SIZE."""
    for i in range(0, len(rows), BATCH_SIZE):
        session.run(cypher, rows=rows[i : i + BATCH_SIZE])


def vider_graphe(session):
    """Vide le graphe par lots de 10 000 nœuds pour rester idempotent sans saturer la RAM."""
    total_deleted = 0
    while True:
        res = session.run(
            "MATCH (n) WITH n LIMIT 10000 DETACH DELETE n RETURN count(*) AS deleted"
        ).single()
        nb = res["deleted"]
        total_deleted += nb
        if nb == 0:
            break
    if total_deleted > 0:
        logger.info(f"[Neo4j] Graphe nettoyé ({total_deleted} anciens nœuds supprimés)")


def creer_contraintes_et_index(session):
    """Crée les contraintes d'unicité et index AVANT l'import des relations."""
    statements = [
        "CREATE CONSTRAINT user_id_unique IF NOT EXISTS FOR (u:User) REQUIRE u.id IS UNIQUE",
        "CREATE CONSTRAINT post_id_unique IF NOT EXISTS FOR (p:Post) REQUIRE p.id IS UNIQUE",
        "CREATE INDEX user_city_idx IF NOT EXISTS FOR (u:User) ON (u.city)",
        "CREATE INDEX post_likes_idx IF NOT EXISTS FOR (p:Post) ON (p.likes_count)",
    ]
    for stmt in statements:
        session.run(stmt)
    logger.info("[Neo4j] Contraintes UNIQUE et index Cypher prêts")


def migrer_users(cur, session):
    """Charge les nœuds (:User) légers (sans email, company ni bio)."""
    rows = cur.execute(
        "SELECT id, pseudo, full_name, city, created_at FROM users"
    ).fetchall()

    payload = []
    user_dates = {}
    for uid, pseudo, full_name, city, created_at in rows:
        user_dates[uid] = parse_date(created_at)
        payload.append({
            "id": uid,
            "pseudo": pseudo,
            "full_name": full_name,
            "city": city,  # Si None, Neo4j ne crée simplement pas la propriété city
        })

    cypher = """
    UNWIND $rows AS row
    CREATE (u:User {id: row.id, pseudo: row.pseudo, full_name: row.full_name})
    SET u.city = row.city
    """
    run_batches(session, cypher, payload)
    logger.info(f"[Neo4j] Nœuds (:User) créés : {len(payload)}")
    return len(payload), user_dates


def migrer_posts_et_wrote(cur, session):
    """Charge les nœuds (:Post) squelettes (sans texte) et les relations (:User)-[:WROTE]->(:Post)."""
    likes_count = dict(
        cur.execute("SELECT post_id, COUNT(*) FROM likes GROUP BY post_id").fetchall()
    )
    rows = cur.execute("SELECT id, author_id, created_at FROM posts").fetchall()

    posts_payload = []
    wrote_payload = []
    post_dates = {}
    for pid, author_id, created_at in rows:
        dt = parse_date(created_at)
        post_dates[pid] = dt
        posts_payload.append({
            "id": pid,
            "created_at": dt.isoformat() if dt else None,
            "likes_count": likes_count.get(pid, 0),
        })
        wrote_payload.append({"author_id": author_id, "post_id": pid})

    cypher_posts = """
    UNWIND $rows AS row
    CREATE (p:Post {
        id: row.id,
        created_at: localdatetime(row.created_at),
        likes_count: row.likes_count
    })
    """
    run_batches(session, cypher_posts, posts_payload)

    cypher_wrote = """
    UNWIND $rows AS row
    MATCH (u:User {id: row.author_id})
    MATCH (p:Post {id: row.post_id})
    CREATE (u)-[:WROTE]->(p)
    """
    run_batches(session, cypher_wrote, wrote_payload)
    logger.info(f"[Neo4j] Nœuds (:Post) et relations [:WROTE] créés : {len(posts_payload)}")
    return len(posts_payload), len(wrote_payload), post_dates


def migrer_follows(cur, session, user_dates):
    """Charge les relations orientées (follower)-[:FOLLOWS]->(followee) avec date_anomaly."""
    rows = cur.execute(
        "SELECT follower_id, followee_id, created_at FROM follows"
    ).fetchall()

    payload = []
    nb_anomalies = 0
    for u1, u2, created_at in rows:
        dt = parse_date(created_at)
        dt1, dt2 = user_dates.get(u1), user_dates.get(u2)
        date_anomaly = bool(dt and ((dt1 and dt < dt1) or (dt2 and dt < dt2)))
        if date_anomaly:
            nb_anomalies += 1
        payload.append({
            "follower_id": u1,
            "followee_id": u2,
            "created_at": dt.isoformat() if dt else None,
            "date_anomaly": date_anomaly,
        })

    cypher = """
    UNWIND $rows AS row
    MATCH (a:User {id: row.follower_id})
    MATCH (b:User {id: row.followee_id})
    CREATE (a)-[:FOLLOWS {
        created_at: localdatetime(row.created_at),
        date_anomaly: row.date_anomaly
    }]->(b)
    """
    run_batches(session, cypher, payload)
    logger.info(f"[Neo4j] Relations [:FOLLOWS] créées : {len(payload)} (dont {nb_anomalies} anomalies de date)")
    return len(payload), nb_anomalies


def migrer_likes(cur, session, post_dates):
    """Charge les relations (user)-[:LIKED]->(post) avec date_anomaly."""
    rows = cur.execute("SELECT user_id, post_id, created_at FROM likes").fetchall()

    payload = []
    nb_anomalies = 0
    for uid, pid, created_at in rows:
        dt = parse_date(created_at)
        dt_post = post_dates.get(pid)
        date_anomaly = bool(dt and dt_post and dt < dt_post)
        if date_anomaly:
            nb_anomalies += 1
        payload.append({
            "user_id": uid,
            "post_id": pid,
            "created_at": dt.isoformat() if dt else None,
            "date_anomaly": date_anomaly,
        })

    cypher = """
    UNWIND $rows AS row
    MATCH (u:User {id: row.user_id})
    MATCH (p:Post {id: row.post_id})
    CREATE (u)-[:LIKED {
        created_at: localdatetime(row.created_at),
        date_anomaly: row.date_anomaly
    }]->(p)
    """
    run_batches(session, cypher, payload)
    logger.info(f"[Neo4j] Relations [:LIKED] créées : {len(payload)} (dont {nb_anomalies} anomalies de date)")
    return len(payload), nb_anomalies


def enregistrer_log_mongo_si_dispo(status, total, duree, anomalies=None, error=None):
    """Enregistre aussi la trace dans MongoDB migrations_log si le serveur Mongo tourne."""
    try:
        client = MongoClient("mongodb://localhost:27017/", serverSelectionTimeoutMS=2000)
        log_migration_mongo(client[MONGO_DB], "migrate_neo4j.py", SQLITE_DB, status, total, duree, anomalies, error)
        client.close()
    except Exception:
        pass


def main():
    t0 = time.perf_counter()
    con = sqlite3.connect(SQLITE_DB)
    driver = GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASSWORD))

    try:
        logger.info(f"=== Début migration Neo4j ({SQLITE_DB} -> Neo4j) ===")
        driver.verify_connectivity()
        cur = con.cursor()

        with driver.session() as session:
            vider_graphe(session)
            creer_contraintes_et_index(session)
            nb_users, user_dates = migrer_users(cur, session)
            nb_posts, nb_wrote, post_dates = migrer_posts_et_wrote(cur, session)
            nb_follows, fol_anom = migrer_follows(cur, session, user_dates)
            nb_likes, lik_anom = migrer_likes(cur, session, post_dates)

        total_elements = nb_users + nb_posts + nb_wrote + nb_follows + nb_likes
        duree = time.perf_counter() - t0
        anomalies = {
            "follows_date_anomaly": fol_anom,
            "likes_date_anomaly": lik_anom,
        }

        log_migration_sqlite(SQLITE_DB, "migrate_neo4j.py", "SUCCESS", total_elements)
        enregistrer_log_mongo_si_dispo("SUCCESS", total_elements, duree, anomalies)
        logger.info(
            f"=== Migration Neo4j terminée en {duree:.2f}s "
            f"({nb_users + nb_posts} nœuds, {nb_wrote + nb_follows + nb_likes} relations) ==="
        )

    except Exception as e:
        duree = time.perf_counter() - t0
        logger.exception(f"Erreur pendant la migration Neo4j : {e}")
        log_migration_sqlite(SQLITE_DB, "migrate_neo4j.py", "ERROR", 0)
        enregistrer_log_mongo_si_dispo("ERROR", 0, duree, error=str(e))
        raise
    finally:
        con.close()
        driver.close()


if __name__ == "__main__":
    main()