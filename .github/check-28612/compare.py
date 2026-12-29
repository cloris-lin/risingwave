"""Deterministic SQL syntax comparison. No data or execution engine is needed."""
from itertools import product
from pathlib import Path
import subprocess

seeds = [
    "SELECT 1 AS x",
    "SELECT s.x FROM s",
    "VALUES (1), (2)",
    "WITH a AS (SELECT 2 AS x) SELECT x FROM a",
    "SELECT x FROM s ORDER BY x LIMIT 2",
    "SELECT count(*) AS x FROM s GROUP BY k",
    "SELECT '(a)' AS x /* ) */",
    "SELECT x FROM (SELECT 1 AS x) AS v",
    "SELECT * FROM (s NATURAL JOIN u)",
    "SELECT * FROM ((SELECT 1) AS v CROSS JOIN u)",
]
ops = [
    "", " UNION SELECT 2", " UNION ALL (VALUES (3))",
    " INTERSECT SELECT 3", " EXCEPT (SELECT 4)",
    " UNION SELECT 2 INTERSECT SELECT 3",
    " EXCEPT SELECT 2 UNION ALL SELECT 3",
    " UNION CORRESPONDING BY (x) SELECT 2 AS x",
    " INTERSECT (SELECT 2 UNION SELECT 3)", " UNION",
]
tails = [
    "", " ORDER BY 1", " LIMIT 2", " OFFSET 1",
    " LIMIT 2 OFFSET 1", " OFFSET 1 LIMIT 2",
    " FETCH FIRST 1 ROW ONLY",
    " ORDER BY 1 OFFSET 1 FETCH NEXT 2 ROWS ONLY",
    " ORDER BY 1 FETCH FIRST 2 ROWS WITH TIES",
    " LIMIT 2 FETCH FIRST 1 ROW ONLY",
]
contexts = [
    "{q}", "{q} AS d", "{q} d (x)", '{q} AS "left" (x)',
    "({q}) AS d", "(({q}))",
    "({q} AS d CROSS JOIN t)",
    "({q} LEFT JOIN t ON true)",
    "({q} d NATURAL JOIN t)",
    "(({q} AS d INNER JOIN t USING (x)))",
    "(t RIGHT JOIN {q} AS d ON d.x = t.x)",
    "t CROSS JOIN LATERAL {q} d",
    "({q} UNION ALL SELECT 5) AS d",
    "({q} ORDER BY 1 LIMIT 3) d",
    "({q} AS d JOIN (t CROSS JOIN u) ON true)",
    "{q} AS d, t",
    "({q} AS d)", "(LATERAL {q})", "({q} JOIN t)", "({q} UNION)",
]
outer = [
    "SELECT * FROM {}", "SELECT DISTINCT x FROM {}",
    "SELECT 1 FROM {} WHERE true", "SELECT * FROM {} ORDER BY 1",
    "SELECT x FROM {} LIMIT 1", "SELECT count(*) FROM {} GROUP BY x",
    "SELECT x + 1 AS y FROM {} WHERE x IS NOT NULL",
    "SELECT * FROM {} UNION ALL SELECT 1",
    "WITH w AS (SELECT * FROM {}) SELECT * FROM w",
    "SELECT * FROM (SELECT * FROM {}) AS outer_q",
]

def generate():
    for seed, op, tail, rel, statement in product(seeds, ops, tails, contexts, outer):
        q = f"(({seed}){op}{tail})"
        yield statement.format(rel.format(q=q))

def check():
    path = Path("cases.sql")
    with path.open("rb") as a, path.open("rb") as b, path.open("rb") as inputs:
        with subprocess.Popen(["./base", "compare"], stdin=a, stdout=subprocess.PIPE) as base, \
             subprocess.Popen(["./head", "compare"], stdin=b, stdout=subprocess.PIPE) as head:
            accepted = rejected = changes = ast_changes = 0
            for i, sql in enumerate(inputs):
                row1, row2 = base.stdout.readline(), head.stdout.readline()
                prefix = str(i).encode() + b"\t"
                for row in (row1, row2):
                    assert row.startswith(prefix + b"OK\t[") or row == prefix + b"ERR\n", (i, row[:120])
                ok1, ok2 = row1.startswith(prefix + b"OK\t"), row2.startswith(prefix + b"OK\t")
                if ok1 != ok2:
                    changes += 1
                elif ok1:
                    accepted += 1
                    ast_changes += row1 != row2
                else:
                    rejected += 1
                if row1 != row2 and changes + ast_changes <= 5:
                    print("Mismatch:", i, sql.decode().strip())
            assert base.stdout.read() == head.stdout.read() == b""
            assert base.wait() == head.wait() == 0
    print(f"PARITY matched_accept={accepted} matched_reject={rejected} status_diff={changes} ast_debug_diff={ast_changes}")
    assert accepted + rejected == 200_000 and accepted and rejected
    assert changes == ast_changes == 0

if __name__ == "__main__":
    cases = list(generate())
    assert len(cases) == len(set(cases)) == 200_000
    Path("cases.sql").write_text("".join(sql + "\n" for sql in cases))
    print("CORPUS 200000 unique SQL statements, diagnostics excluded", flush=True)
    check()
