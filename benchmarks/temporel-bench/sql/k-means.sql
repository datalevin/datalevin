WITH RECURSIVE centers(t, k, x, y) USING KEY (k) AS (
    VALUES (0, 0, 25::DOUBLE, 25::DOUBLE), (0, 1, 75::DOUBLE, 75::DOUBLE)
    UNION ALL
    SELECT t + 1, k, avg(x), avg(y)
    FROM (
        SELECT c.t, c.k, p.x, p.y
        FROM centers c CROSS JOIN samples p
        WHERE c.t < STEPS
        QUALIFY row_number() OVER (
            PARTITION BY p.i
            ORDER BY (c.x-p.x)*(c.x-p.x) + (c.y-p.y)*(c.y-p.y), c.k
        ) = 1
    ) AS assignments
    GROUP BY t, k
)
SELECT k, x, y FROM centers WHERE t = STEPS
