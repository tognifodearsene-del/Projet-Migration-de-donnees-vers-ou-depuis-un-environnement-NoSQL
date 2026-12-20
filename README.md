# SAÉ NoSQL — Migration SQLite vers MongoDB et Neo4j (Cas LinkIt)

**Auteur** : Arsène Tognifode  
**Formation** : BUT 3 Science des Données — Semestre 5 (Université de Lille)  

## Contenu du dossier

- `rapport_final_linkit.pdf` : rapport complet (analyse source, modélisation cible, migration ETL, validation, comparatif de performances et conclusion).
- `data/` : bases SQLite sources fournies (`linkit_source.db` et `linkit_source_mini.db`).
- `scripts/` : ensemble des scripts Python développés :
  - **Étape 1 (Analyse)** : `analyse.py`, `analyse2.py`, `anomalies.py`
  - **Étape 3 (Migration et validation)** : `test_connexions.py`, `etl_utils.py`, `migrate_mongo.py`, `migrate_neo4j.py`, `validate.migrate.py`
  - **Étape 4 (Comparatif de performances)** : `benchmarck.py`, `bench_graphe.py`, `bench_doc.py`, `plans_execution.py`, `bench_scaling.py`
  - **Export des bases cibles** : `export_bases.py`
- `resultats_et_logs/` : journal d'exécution (`migration.log`) et résultats JSON des mesures de performances, plans d'exécution et test de montée en charge.
- `exports/` :
  - `mongodb/` : export JSON des 5 collections de la base `linkit` (`users.json`, `posts.json`, `likes.json`, `messages.json`, `migrations_log.json`).
  - `neo4j/` : export CSV des nœuds et relations (`users.csv`, `posts.csv`, `follows.csv`, `wrote.csv`, `liked.csv`) accompagné de `schema.cypher` (contraintes et index).

## Ordre d'exécution pour rejouer le projet

Prérequis : Python 3 avec `pymongo` et `neo4j`, une instance locale MongoDB (`localhost:27017`), une base Neo4j démarrée (`bolt://localhost:7687`), et les fichiers de `data/` (`linkit_source.db` et `linkit_source_mini.db`) copiés dans `scripts/` avant exécution.

1. **Analyse de la base source**
   ```bash
   python analyse.py
   python analyse2.py
   python anomalies.py
   ```
2. **Migration et validation**
   ```bash
   python test_connexions.py
   python migrate_mongo.py          # base mini -> linkit_mini
   python migrate_mongo.py full     # base complète -> linkit
   python migrate_neo4j.py full     # base complète -> neo4j
   python validate.migrate.py
   ```
3. **Comparatif SQLite / NoSQL**
   ```bash
   python benchmarck.py             # génère linkit_source_indexed.db
   python bench_graphe.py
   python bench_doc.py
   python plans_execution.py
   python bench_scaling.py          # nécessite Neo4j en mode mini puis retour en mode full
   ```
4. **Export des bases cibles**
   ```bash
   python export_bases.py
   ```
