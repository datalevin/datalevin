"""Compare PostgreSQL plan rows and native estimates on identical exported datoms."""
import csv
from decimal import Decimal
import os
from pathlib import Path
import subprocess
import sys


def validate(folder):
    expected = {}
    with (folder / "estimates.tsv").open() as f:
        for name, estimated, actual in csv.reader(f, delimiter="\t"):
            expected[name] = float(estimated), int(actual)
    # Same deterministic tie-break as the native top-k on this fixture.
    degrees = dict((int(k), int(v)) for k, v in csv.reader(
        (folder / "degrees.tsv").read_text().splitlines(), delimiter="\t"))
    hot = min(k for k, v in degrees.items() if v == max(degrees.values()))
    queries = {"uniform_range": "SELECT * FROM b WHERE a >= 1001 AND a < 2001",
               "mcv": f"SELECT * FROM c WHERE b = {hot}",
               "key_equality_join": "SELECT c.id, d.id FROM c JOIN c d USING (b)"}
    for group in [1, 2]:
        where = f" WHERE a.g = {group}"
        ab = " FROM a JOIN b ON b.a = a.id"
        abc = ab + " JOIN c ON c.b = b.id"
        for label, statement in [("base", "SELECT * FROM a" + where),
                                 ("ab", "SELECT *" + ab + where),
                                 ("abc", "SELECT *" + abc + where),
                                 ("filtered", "SELECT *" + abc + where + " AND c.keep")]:
            queries[label + str(group)] = statement
    sql = """
CREATE TEMP TABLE a(id bigint PRIMARY KEY, g bigint NOT NULL);
CREATE TEMP TABLE b(id bigint PRIMARY KEY, a bigint NOT NULL REFERENCES a);
CREATE TEMP TABLE c(id bigint PRIMARY KEY, b bigint NOT NULL REFERENCES b, keep boolean NOT NULL);
\\copy a FROM 'a.tsv'
\\copy b FROM 'b.tsv'
\\copy c FROM 'c.tsv'
CREATE INDEX ON a(g);
CREATE INDEX ON b(a);
CREATE INDEX ON c(b);
SET default_statistics_target = 100;
SET max_parallel_workers_per_gather = 0;
ANALYZE a;
ANALYZE b;
ANALYZE c;
CREATE FUNCTION pg_temp.cardinality(q text) RETURNS jsonb LANGUAGE plpgsql AS $$
DECLARE plan json; BEGIN EXECUTE 'EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) ' || q INTO plan;
RETURN plan->0->'Plan'; END $$;
SELECT version();
"""
    for label, query in queries.items():
        sql += f"SELECT '{label}', p->>'Plan Rows', p->>'Actual Rows' FROM pg_temp.cardinality('{query}') AS p;\n"
    audit = f"""
SELECT 'pg_stats', attname, n_distinct, cardinality(most_common_freqs),
       {hot} = ANY(most_common_vals::text::bigint[]), array_length(histogram_bounds,1)
FROM pg_stats WHERE schemaname = (SELECT nspname FROM pg_namespace WHERE oid=pg_my_temp_schema())
AND tablename='c' AND attname='b';
"""
    sql += audit
    sql += "ALTER TABLE c ALTER COLUMN b SET STATISTICS 1000; ANALYZE c(b);\n"
    for label, q in [("mcv_target1000", queries["mcv"]), ("key_join_target1000", queries["key_equality_join"])]:
        sql += f"SELECT '{label}', p->>'Plan Rows', p->>'Actual Rows' FROM pg_temp.cardinality('{q}') AS p;\n"
    sql += audit
    sql += """
CREATE TEMP TABLE native_degrees(id bigint PRIMARY KEY, degree bigint);
\\copy native_degrees FROM 'degrees.tsv'
SET enable_seqscan = off;
SELECT 'mismatched_keys', count(*) FROM b FULL JOIN native_degrees USING (id)
WHERE b.id IS NULL OR degree IS DISTINCT FROM (SELECT count(*) FROM c WHERE c.b=b.id);
SELECT 'indexed_range', count(*) FROM b WHERE a >= 1001 AND a < 2001;
"""
    p = subprocess.run([os.getenv("PSQL", "psql"), "-XqAt", "-F", "\t",
                        "-v", "ON_ERROR_STOP=1", "-d", os.getenv("PGDATABASE", "postgres")],
                       cwd=folder, input=sql, text=True, capture_output=True)
    if p.returncode:
        raise RuntimeError(p.stderr)
    lines = iter(p.stdout.splitlines())
    version = next(lines)
    result = []
    audits = []
    for line in lines:
        name, *v = line.split("\t")
        if name == "pg_stats":
            audits.append(v)
        elif name == "mismatched_keys":
            assert v == ["0"], v
        elif name == "indexed_range":
            assert int(v[0]) == expected["uniform_range"][1]
        else:
            pg, truth = (int(Decimal(x)) for x in v)
            ours, actual = expected[name]
            assert truth == actual, (name, truth, actual)
            if name in {"uniform_range", "base1", "base2", "ab1", "ab2"}:
                assert ours == truth and abs(pg - truth) <= .05 * truth, (name, ours, pg, truth)
            result.append((folder.name, name, ours, pg, truth))
    assert len(result) == len(expected) == len(queries) + 2
    assert len(audits) == 2
    print(folder.name, version, "b column stats (NDV, MCV count, hot key present, bounds)", audits, file=sys.stderr)
    return result


if __name__ == "__main__":
    writer = csv.writer(sys.stdout, lineterminator="\n")
    writer.writerow(["layout", "prefix", "histogram_rows", "postgres_rows", "actual_rows"])
    for path in sys.argv[1:]:
        writer.writerows(validate(Path(path).resolve()))
