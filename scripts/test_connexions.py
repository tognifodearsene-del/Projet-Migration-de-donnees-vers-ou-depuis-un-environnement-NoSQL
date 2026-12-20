import sqlite3
from pymongo import MongoClient
from neo4j import GraphDatabase

# 1. Test SQLite (sur la version mini pour commencer)
con = sqlite3.connect("linkit_source_mini.db")
nb_users = con.execute("SELECT COUNT(*) FROM users").fetchone()[0]
print("SQLite OK ! Users dans mini :", nb_users)
con.close()

# 2. Test MongoDB
client = MongoClient("mongodb://localhost:27017/", serverSelectionTimeoutMS=3000)
client.admin.command("ping")
print("MongoDB OK ! Bases :", client.list_database_names())
client.close()

# 3. Test Neo4j (remplace TON_MOT_DE_PASSE par ton vrai mot de passe Neo4j)
driver = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", "password"))
driver.verify_connectivity()
print("Neo4j OK !")
driver.close