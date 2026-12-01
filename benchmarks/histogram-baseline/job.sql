CREATE TEMP TABLE companies(id bigint PRIMARY KEY, country text);
CREATE TEMP TABLE credits(id bigint PRIMARY KEY, company bigint REFERENCES companies);
\copy companies FROM 'companies.tsv'
\copy credits FROM 'credits.tsv'
CREATE INDEX ON companies(country);
CREATE INDEX ON credits(company);
SET default_statistics_target=100;
SET max_parallel_workers_per_gather=0;
ANALYZE companies;
ANALYZE credits;
CREATE TEMP TABLE native(code text, base double precision, base_actual bigint,
                        joined double precision, join_actual bigint, root text);
\copy native FROM 'job.tsv'
CREATE FUNCTION pg_temp.plan(q text) RETURNS jsonb LANGUAGE plpgsql AS $$
DECLARE plan json; BEGIN EXECUTE 'EXPLAIN (ANALYZE, TIMING OFF, FORMAT JSON) ' || q INTO plan;
RETURN plan->0->'Plan'; END $$;
CREATE TEMP TABLE comparison AS
SELECT native.*, (b->>'Plan Rows')::bigint AS pg_base, (j->>'Plan Rows')::bigint AS pg_join,
       (b->>'Actual Rows')::numeric AS pg_base_actual, (j->>'Actual Rows')::numeric AS pg_join_actual
FROM native, LATERAL pg_temp.plan(format('SELECT * FROM companies WHERE country=%L',code)) b,
LATERAL pg_temp.plan(format('SELECT * FROM companies JOIN credits ON company=companies.id WHERE country=%L',code)) j;
DO $$ BEGIN IF EXISTS (SELECT FROM comparison WHERE base_actual <> pg_base_actual OR join_actual <> pg_join_actual)
THEN RAISE EXCEPTION 'JOB prefix answer mismatch'; END IF; END $$;
COPY (SELECT code,base,pg_base,base_actual,joined,pg_join,join_actual,root FROM comparison ORDER BY code)
TO STDOUT WITH CSV HEADER;
