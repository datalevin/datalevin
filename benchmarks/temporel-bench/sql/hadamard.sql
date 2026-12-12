WITH RECURSIVE product(t, i, x) USING KEY (i) AS (
    SELECT 0, i, initial FROM samples
    UNION ALL
    SELECT t + 1, i, p.x * s.factor
    FROM product p JOIN samples s USING (i)
    WHERE t < STEPS
)
SELECT i, x FROM product WHERE t = STEPS
