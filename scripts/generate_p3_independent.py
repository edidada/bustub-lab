"""Generate SQLLogicTests using SQLite as an independent result oracle (CI only)."""
import json
import random
import sqlite3
from pathlib import Path

rng = random.Random(15445)
db = sqlite3.connect(":memory:")
blocks = []
queries = 0


def statement(sql):
    db.execute(sql)
    blocks.append("statement ok\n" + sql + ";\n\n")


def query(sql, ensure=""):
    global queries
    rows = db.execute(sql).fetchall()
    expected = "\n".join(" ".join("integer_null" if x is None else str(x) for x in row) for row in rows)
    blocks.append("query rowsort" + ensure + "\n" + sql + ";\n----\n" + expected + "\n\n")
    queries += 1


def literal(x):
    return "NULL" if x is None else "'" + x + "'" if isinstance(x, str) else str(x)


def populate(table, rows):
    for start in range(0, len(rows), 40):
        batch = rows[start:start + 40]
        statement("INSERT INTO " + table + " VALUES " + ",".join("(" + ",".join(map(literal, row)) + ")" for row in batch))


statement("CREATE TABLE oracle_left(id INT, k INT, g INT)")
statement("CREATE TABLE oracle_right(id INT, k INT, g INT)")
left = [(i, None if i % 13 == 0 else rng.randrange(31), rng.randrange(5)) for i in range(240)]
right = [(i + 1000, None if i % 17 == 0 else rng.randrange(35), rng.randrange(5)) for i in range(310)]
populate("oracle_left", left)
populate("oracle_right", right)
for join in ["INNER JOIN", "LEFT JOIN"]:
    for condition in ["l.k=r.k", "l.k=r.k AND r.g=l.g", "r.k=l.k AND l.g=r.g", "l.k=r.k AND l.g<r.g"]:
        query("SELECT l.id,r.id FROM oracle_left l " + join + " oracle_right r ON " + condition)
for col in ["k", "g"]:
    query("SELECT " + col + ",COUNT(*),COUNT(k),SUM(id),MIN(id),MAX(id) FROM oracle_left GROUP BY " + col)
query("SELECT COUNT(*),SUM(id),MIN(id),MAX(id) FROM oracle_left WHERE id<0")
for i in range(40):
    cutoff = rng.randrange(240)
    query(f"SELECT id,k,g FROM oracle_left WHERE id>{cutoff} AND g={i % 5}")
statement("CREATE INDEX oracle_id ON oracle_left(id)")
query("SELECT id,k,g FROM oracle_left WHERE id=k+1")
for i in range(20):
    first, second = rng.randrange(240), rng.randrange(240)
    query(f"SELECT id,k,g FROM oracle_left WHERE id={first} OR id={second}", " +ensure:index_scan")
statement("UPDATE oracle_left SET g=g+10 WHERE id<20")
statement("DELETE FROM oracle_left WHERE id>=220")
query("SELECT id,k,g FROM oracle_left WHERE id=5 OR id=225", " +ensure:index_scan")
query("SELECT id,k,g FROM oracle_left ORDER BY id", " +ensure:index_scan")
statement("CREATE TABLE oracle_composite(a INT, b INT, c INT)")
populate("oracle_composite", [(i // 5, i % 5, 100 - i) for i in range(100)])
statement("CREATE INDEX oracle_ab ON oracle_composite(a,b)")
for i in range(10):
    query(f"SELECT * FROM oracle_composite WHERE a={i}", " +ensure:index_scan")
    query(f"SELECT * FROM oracle_composite WHERE a={i} AND b=2", " +ensure:index_scan")
statement("CREATE TABLE oracle_sort(id INT, payload VARCHAR(512))")
rows = [(i, "item" + str(i).zfill(4) + "x" * 280) for i in range(750)]
rng.shuffle(rows)
populate("oracle_sort", rows)
query("SELECT id,payload FROM oracle_sort ORDER BY id DESC")
# The starter planner requires ORDER BY columns to remain in the projected schema.
query("SELECT id,payload FROM oracle_sort ORDER BY payload DESC LIMIT 23")
query("SELECT id,k,RANK() OVER (PARTITION BY g ORDER BY k NULLS LAST) FROM oracle_left")
query("SELECT id,SUM(id) OVER (PARTITION BY g ORDER BY id) FROM oracle_left")
statement("CREATE TABLE oracle_skew_left(id INT, k INT)")
statement("CREATE TABLE oracle_skew_right(id INT, k INT, payload VARCHAR(512))")
populate("oracle_skew_left", [(i, 1 if i < 80 else 2) for i in range(100)])
populate("oracle_skew_right", [(i, 1, "y" * 280) for i in range(160)])
query("SELECT l.k,COUNT(*),SUM(r.id) FROM oracle_skew_left l LEFT JOIN oracle_skew_right r ON l.k=r.k GROUP BY l.k", " +ensure:hash_join")
path = Path("test/sql/p3-independent.slt")
path.write_text("".join(blocks), encoding="utf-8")
Path("oracle.json").write_text(json.dumps({"seed":15445,"queries":queries,"engine":"sqlite3","sqlite_version":sqlite3.sqlite_version}, indent=2) + "\n")
print("Generated", queries, "independent SQL comparisons")
