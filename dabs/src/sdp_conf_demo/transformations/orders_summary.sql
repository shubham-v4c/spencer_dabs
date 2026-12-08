-- SQL transformation: aggregates the Python output by month.
-- Both the source table and the destination table are resolved ONLY
-- from the pipeline `configuration` map via ${catalog}/${schema}
-- interpolation -- no hardcoded catalog or schema anywhere.
CREATE OR REFRESH MATERIALIZED VIEW
IDENTIFIER('${catalog}.${schema}.orders_by_month')
AS
SELECT
  month(o_orderdate) AS order_month,
  count(*) AS order_count,
  round(sum(o_totalprice), 2) AS total_price
FROM IDENTIFIER('${catalog}.${schema}.orders_source')
GROUP BY month(o_orderdate)
