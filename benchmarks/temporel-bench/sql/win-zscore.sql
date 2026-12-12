WITH RECURSIVE sums(i, s) AS (
    SELECT 0, 0::BIGINT
    UNION ALL
    SELECT a.i, r.s + a.v - coalesce(b.v, 0)
    FROM sums r
    JOIN samples a ON a.i = r.i + 1
    LEFT JOIN samples b ON b.i = a.i - WIDTH
), squares(i, sq) AS (
    SELECT 0, 0::BIGINT
    UNION ALL
    SELECT a.i, r.sq + a.v * a.v - coalesce(b.v * b.v, 0)
    FROM squares r
    JOIN samples a ON a.i = r.i + 1
    LEFT JOIN samples b ON b.i = a.i - WIDTH
), stats AS (
    SELECT i, v, s / WIDTH AS mu, sq / WIDTH AS ms
    FROM samples JOIN sums USING (i) JOIN squares USING (i)
    WHERE i >= WIDTH
)
SELECT i, CASE WHEN ms > mu * mu THEN (v - mu) / sqrt(ms - mu * mu)
               ELSE 0.0 END
FROM stats
