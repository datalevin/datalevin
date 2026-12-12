SELECT i, coalesce((v - avg(v) OVER w) / nullif(stddev_pop(v) OVER w, 0), 0)
FROM samples
WINDOW w AS (ORDER BY i ROWS BETWEEN PREV PRECEDING AND CURRENT ROW)
QUALIFY i >= WIDTH
