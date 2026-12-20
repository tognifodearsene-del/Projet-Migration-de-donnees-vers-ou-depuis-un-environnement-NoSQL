import sqlite3
import sys
import time
from collections import defaultdict
from pymongo import MongoClient, ASCENDING, DESCENDING
from etl_utils import (
    init_logger,
    parse_date,
    nettoyer_texte,
    log_migration_sqlite,
    log_migration_mongo,
)

# --- CONFIGURATION : mini par défaut, ou "full" en argument ---
MODE_FULL = len(sys.argv) > 1 and sys.argv[1].lower() == "full"
SQLITE_DB = "linkit_source.db" if MODE_FULL else "linkit_source_mini.db"
MONGO_DB = "linkit" if MODE_FULL else "linkit_mini"
MONGO_URI = "mongodb://localhost:27017/"
BATCH_SIZE = 5000

logger = init_logger()


def insert_par_lots(collection, docs):
    """Insère une liste de documents par paquets de BATCH_SIZE."""
    for i in range(0, len(docs), BATCH_SIZE):
        collection.insert_many(docs[i : i + BATCH_SIZE], ordered=False)


def migrer_users(cur, db):
    """Extrait users de SQLite, normalise les dates et charge dans MongoDB."""
    db["users"].drop()
    rows = cur.execute(
        "SELECT id, pseudo, full_name, email, city, company, bio, created_at FROM users"
    ).fetchall()

    docs = []
    users_info = {}
    for uid, pseudo, full_name, email, city, company, bio, created_at in rows:
        dt = parse_date(created_at)
        docs.append({
            "_id": uid,
            "pseudo": pseudo,
            "full_name": full_name,
            "email": email,
            "city": city,
            "company": company,
            "bio": bio,
            "created_at": dt,
        })
        users_info[uid] = {
            "id": uid,
            "pseudo": pseudo,
            "full_name": full_name,
            "city": city,
            "created_at": dt,
        }

    insert_par_lots(db["users"], docs)
    db["users"].create_index([("pseudo", ASCENDING)], unique=True)
    db["users"].create_index([("email", ASCENDING)], unique=True, sparse=True)
    db["users"].create_index([("city", ASCENDING)])
    logger.info(f"[MongoDB] users migrés : {len(docs)}")
    return users_info


def migrer_posts(cur, db, users_info):
    """Construit et charge les documents posts enrichis (author, tags, comments, compteurs, anomalies)."""
    db["posts"].drop()

    # 1. Pré-charger les tags par post
    tags_by_post = defaultdict(list)
    for pid, tag_name in cur.execute(
        "SELECT pt.post_id, t.name FROM post_tags pt JOIN tags t ON pt.tag_id = t.id"
    ):
        tags_by_post[pid].append(tag_name)

    # 2. Pré-charger le nombre de likes par post (Computed Pattern)
    likes_count_by_post = dict(
        cur.execute("SELECT post_id, COUNT(*) FROM likes GROUP BY post_id").fetchall()
    )

    # 3. Lire les posts une première fois pour garder leurs dates en mémoire
    post_rows = cur.execute(
        "SELECT id, author_id, title, content, created_at FROM posts"
    ).fetchall()
    posts_dates = {pid: parse_date(created_at) for pid, _, _, _, created_at in post_rows}

    # 4. Pré-charger et nettoyer les commentaires groupés par post (Bounded Embedding)
    stats = {
        "posts_title_null": 0,
        "posts_title_empty": 0,
        "posts_content_empty": 0,
        "posts_date_before_author": 0,
        "comments_content_null": 0,
        "comments_content_empty": 0,
        "comments_date_anomaly": 0,
    }
    comments_by_post = defaultdict(list)
    total_comments = 0
    for cid, pid, uid, content, created_at in cur.execute(
        "SELECT id, post_id, user_id, content, created_at FROM comments ORDER BY created_at ASC"
    ):
        total_comments += 1
        texte, is_empty, empty_type = nettoyer_texte(content)
        if empty_type == "null":
            stats["comments_content_null"] += 1
        elif empty_type == "empty":
            stats["comments_content_empty"] += 1

        dt_com = parse_date(created_at)
        dt_post = posts_dates.get(pid)
        dt_user = users_info[uid]["created_at"]
        date_anomaly = bool(
            dt_com and ((dt_post and dt_com < dt_post) or (dt_user and dt_com < dt_user))
        )
        if date_anomaly:
            stats["comments_date_anomaly"] += 1

        comments_by_post[pid].append({
            "id": cid,
            "user_id": uid,
            "user_pseudo": users_info[uid]["pseudo"],
            "content": texte,
            "is_empty": is_empty,
            "empty_type": empty_type,
            "created_at": dt_com,
            "date_anomaly": date_anomaly,
        })

    # 5. Assembler les documents posts enrichis
    docs = []
    for pid, author_id, title, content, created_at in post_rows:
        dt_post = posts_dates[pid]
        author = users_info[author_id]
        post_anomalies = []

        titre_propre, titre_vide, titre_type = nettoyer_texte(title)
        if titre_vide:
            post_anomalies.append(f"title_{titre_type}")
            stats[f"posts_title_{titre_type}"] += 1

        contenu_propre, contenu_vide, contenu_type = nettoyer_texte(content)
        if contenu_vide:
            post_anomalies.append(f"content_{contenu_type}")
            stats["posts_content_empty"] += 1

        if dt_post and author["created_at"] and dt_post < author["created_at"]:
            post_anomalies.append("date_before_author")
            stats["posts_date_before_author"] += 1

        coms = comments_by_post.get(pid, [])
        docs.append({
            "_id": pid,
            "author": {
                "id": author["id"],
                "pseudo": author["pseudo"],
                "full_name": author["full_name"],
                "city": author["city"],
            },
            "title": titre_propre,
            "content": contenu_propre,
            "tags": tags_by_post.get(pid, []),
            "created_at": dt_post,
            "likes_count": likes_count_by_post.get(pid, 0),
            "comments_count": len(coms),
            "comments": coms,
            "anomalies": post_anomalies,
        })

    insert_par_lots(db["posts"], docs)
    db["posts"].create_index([("author.id", ASCENDING), ("created_at", DESCENDING)])
    db["posts"].create_index([("tags", ASCENDING)])
    db["posts"].create_index([("created_at", ASCENDING)])
    db["posts"].create_index([("likes_count", DESCENDING)])

    logger.info(f"[MongoDB] posts migrés : {len(docs)} (avec {total_comments} commentaires imbriqués)")
    logger.warning(f"[MongoDB] bilan anomalies posts/comments : {stats}")
    return len(docs), total_comments, posts_dates, stats


def migrer_likes(cur, db, posts_dates):
    """Charge la collection likes dédiée (pour Q7) avec détection des anomalies de date."""
    db["likes"].drop()
    rows = cur.execute("SELECT user_id, post_id, created_at FROM likes").fetchall()

    docs = []
    nb_date_anomalies = 0
    for uid, pid, created_at in rows:
        dt = parse_date(created_at)
        dt_post = posts_dates.get(pid)
        date_anomaly = bool(dt and dt_post and dt < dt_post)
        if date_anomaly:
            nb_date_anomalies += 1

        docs.append({
            "user_id": uid,
            "post_id": pid,
            "created_at": dt,
            "date_anomaly": date_anomaly,
        })

    insert_par_lots(db["likes"], docs)
    db["likes"].create_index([("created_at", ASCENDING)])
    db["likes"].create_index([("user_id", ASCENDING), ("post_id", ASCENDING)], unique=True)
    logger.info(f"[MongoDB] likes migrés : {len(docs)} (dont {nb_date_anomalies} anomalies de date)")
    return len(docs), nb_date_anomalies


def migrer_messages(cur, db, users_info):
    """Extrait messages, marque les anomalies chronologiques et charge dans MongoDB."""
    db["messages"].drop()
    rows = cur.execute(
        "SELECT id, from_user, to_user, content, sent_at FROM messages"
    ).fetchall()

    docs = []
    nb_date_anomalies = 0
    for mid, from_u, to_u, content, sent_at in rows:
        dt = parse_date(sent_at)
        dt_from = users_info[from_u]["created_at"]
        dt_to = users_info[to_u]["created_at"]
        date_anomaly = bool(dt and ((dt_from and dt < dt_from) or (dt_to and dt < dt_to)))
        if date_anomaly:
            nb_date_anomalies += 1

        docs.append({
            "_id": mid,
            "from_user": from_u,
            "to_user": to_u,
            "content": content,
            "sent_at": dt,
            "date_anomaly": date_anomaly,
        })

    insert_par_lots(db["messages"], docs)
    db["messages"].create_index([("from_user", ASCENDING), ("sent_at", DESCENDING)])
    db["messages"].create_index([("to_user", ASCENDING), ("sent_at", DESCENDING)])
    logger.info(f"[MongoDB] messages migrés : {len(docs)} (dont {nb_date_anomalies} anomalies de date)")
    return len(docs), nb_date_anomalies


def main():
    t0 = time.perf_counter()
    con = sqlite3.connect(SQLITE_DB)
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    db = client[MONGO_DB]

    try:
        logger.info(f"=== Début migration MongoDB ({SQLITE_DB} -> {MONGO_DB}) ===")
        client.admin.command("ping")
        cur = con.cursor()

        users_info = migrer_users(cur, db)
        nb_posts, nb_comments, posts_dates, post_stats = migrer_posts(cur, db, users_info)
        nb_likes, likes_anom = migrer_likes(cur, db, posts_dates)
        nb_msg, msg_anom = migrer_messages(cur, db, users_info)

        total_docs = len(users_info) + nb_posts + nb_likes + nb_msg
        duree = time.perf_counter() - t0
        anomalies = {
            **post_stats,
            "likes_date_anomaly": likes_anom,
            "messages_date_anomaly": msg_anom,
        }

        log_migration_sqlite(SQLITE_DB, "migrate_mongo.py", "SUCCESS", total_docs)
        log_migration_mongo(db, "migrate_mongo.py", SQLITE_DB, "SUCCESS", total_docs, duree, anomalies)
        logger.info(
            f"=== Migration MongoDB terminée en {duree:.2f}s "
            f"({total_docs} docs + {nb_comments} commentaires imbriqués) ==="
        )

    except Exception as e:
        duree = time.perf_counter() - t0
        logger.exception(f"Erreur pendant la migration MongoDB : {e}")
        log_migration_sqlite(SQLITE_DB, "migrate_mongo.py", "ERROR", 0)
        try:
            log_migration_mongo(db, "migrate_mongo.py", SQLITE_DB, "ERROR", 0, duree, error=str(e))
        except Exception:
            pass
        raise
    finally:
        con.close()
        client.close()


if __name__ == "__main__":
    main()