WITH RECURSIVE sums(i, s) AS (
    SELECT 0, 0::BIGINT
    UNION ALL
    SELECT a.i, r.s + a.v - coalesce(b.v, 0)
    FROM sums r
    JOIN samples a ON a.i = r.i + 1
    LEFT JOIN samples b ON b.i = a.i - WIDTH
)
SELECT i, s FROM sums WHERE i >= WIDTH
