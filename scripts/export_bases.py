import csv
import os
import sys
import time
from bson import json_util
from neo4j import GraphDatabase
from pymongo import MongoClient

# --- CONFIGURATION ---
MONGO_URI = "mongodb://localhost:27017/"
MONGO_DB = "linkit"

NEO4J_URI = "bolt://localhost:7687"
NEO4J_USER = "neo4j"
NEO4J_PASSWORD = "password"

EXPORT_MONGO_DIR = os.path.join("exports", "mongodb")
EXPORT_NEO4J_DIR = os.path.join("exports", "neo4j")

MONGO_COLLECTIONS = ["users", "posts", "likes", "messages", "migrations_log"]


def fmt_val(v):
    """Formate proprement une valeur Neo4j pour l'écriture CSV."""
    if v is None:
        return ""
    if hasattr(v, "iso_format"):
        return v.iso_format()
    return v


def fmt_mo(path):
    return os.path.getsize(path) / (1024 * 1024)


def exporter_mongodb():
    os.makedirs(EXPORT_MONGO_DIR, exist_ok=True)
    client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    db = client[MONGO_DB]

    print(f"=== EXPORT MONGODB ({MONGO_DB} -> {EXPORT_MONGO_DIR}) ===")
    total_docs = 0
    for name in MONGO_COLLECTIONS:
        out_path = os.path.join(EXPORT_MONGO_DIR, f"{name}.json")
        cursor = db[name].find({}).sort("_id", 1)
        count = 0
        with open(out_path, "w", encoding="utf-8") as f:
            f.write("[\n")
            for doc in cursor:
                if count > 0:
                    f.write(",\n")
                f.write(json_util.dumps(doc, ensure_ascii=False))
                count += 1
            f.write("\n]\n")
        total_docs += count
        print(f"  - {name}.json : {count} documents ({fmt_mo(out_path):.2f} Mo)")

    client.close()
    print(f"Total MongoDB exporté : {total_docs} documents.\n")


def exporter_neo4j():
    os.makedirs(EXPORT_NEO4J_DIR, exist_ok=True)
    driver = GraphDatabase.driver(NEO4J_URI, auth=(NEO4J_USER, NEO4J_PASSWORD))

    print(f"=== EXPORT NEO4J (neo4j -> {EXPORT_NEO4J_DIR}) ===")
    requetes = [
        (
            "users.csv",
            ["id", "pseudo", "full_name", "city"],
            """
            MATCH (u:User)
            RETURN u.id AS id, u.pseudo AS pseudo, u.full_name AS full_name, u.city AS city
            ORDER BY u.id
            """,
        ),
        (
            "posts.csv",
            ["id", "created_at", "likes_count"],
            """
            MATCH (p:Post)
            RETURN p.id AS id, p.created_at AS created_at, p.likes_count AS likes_count
            ORDER BY p.id
            """,
        ),
        (
            "follows.csv",
            ["follower_id", "followee_id", "created_at", "date_anomaly"],
            """
            MATCH (a:User)-[r:FOLLOWS]->(b:User)
            RETURN a.id AS follower_id, b.id AS followee_id,
                   r.created_at AS created_at, r.date_anomaly AS date_anomaly
            ORDER BY a.id, b.id
            """,
        ),
        (
            "wrote.csv",
            ["user_id", "post_id"],
            """
            MATCH (u:User)-[:WROTE]->(p:Post)
            RETURN u.id AS user_id, p.id AS post_id
            ORDER BY u.id, p.id
            """,
        ),
        (
            "liked.csv",
            ["user_id", "post_id", "created_at", "date_anomaly"],
            """
            MATCH (u:User)-[r:LIKED]->(p:Post)
            RETURN u.id AS user_id, p.id AS post_id,
                   r.created_at AS created_at, r.date_anomaly AS date_anomaly
            ORDER BY u.id, p.id
            """,
        ),
    ]

    with driver.session() as session:
        nb_users = session.run("MATCH (u:User) RETURN count(u) AS n").single()["n"]
        if nb_users != 10000:
            print(f"ATTENTION : Neo4j contient {nb_users} Users (attendu 10000 pour la base complète).")

        for filename, headers, query in requetes:
            out_path = os.path.join(EXPORT_NEO4J_DIR, filename)
            count = 0
            with open(out_path, "w", encoding="utf-8", newline="") as f:
                writer = csv.writer(f)
                writer.writerow(headers)
                for record in session.run(query):
                    writer.writerow([fmt_val(record[h]) for h in headers])
                    count += 1
            print(f"  - {filename} : {count} lignes ({fmt_mo(out_path):.2f} Mo)")

    schema_path = os.path.join(EXPORT_NEO4J_DIR, "schema.cypher")
    with open(schema_path, "w", encoding="utf-8") as f:
        f.write(
            "CREATE CONSTRAINT user_id_unique IF NOT EXISTS FOR (u:User) REQUIRE u.id IS UNIQUE;\n"
            "CREATE CONSTRAINT post_id_unique IF NOT EXISTS FOR (p:Post) REQUIRE p.id IS UNIQUE;\n"
            "CREATE INDEX user_city_idx IF NOT EXISTS FOR (u:User) ON (u.city);\n"
            "CREATE INDEX post_likes_idx IF NOT EXISTS FOR (p:Post) ON (p.likes_count);\n"
        )
    print(f"  - schema.cypher créé ({os.path.getsize(schema_path)} octets)")

    driver.close()
    print("Export Neo4j terminé.\n")


def main():
    t0 = time.perf_counter()
    cible = sys.argv[1].lower() if len(sys.argv) > 1 else "all"
    if cible in ("all", "mongo"):
        exporter_mongodb()
    if cible in ("all", "neo4j"):
        exporter_neo4j()
    print(f"=== Exports terminés en {time.perf_counter() - t0:.2f}s ===")


if __name__ == "__main__":
    main()
