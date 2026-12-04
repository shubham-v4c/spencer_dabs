CREATE OR REFRESH MATERIALIZED VIEW IDENTIFIER('${catalog}.${schema}.sales_summary_sql_conf2')
AS
SELECT
  '${catalog}' AS param_catalog,
  '${schema}'  AS param_schema,
  id % 5 AS bucket,
  COUNT(*) AS row_count,
  SUM(id)  AS total_amount
FROM range(500)
GROUP BY ALL;