-- SQL transformation for sdp_job_params_demo.
--
-- :catalog / :schema are PIPELINE PARAMETERS. The calling Lakeflow Job
-- (resources/sdp_job_params_demo.job.yml) passes them down through its
-- pipeline task Parameters, sourced from the JOB's own parameters, whose
-- defaults come from the per-environment bundle variables in databricks.yml.
--
-- '${catalog}' / '${schema}' is the CONFIGURATION map (same source as the
-- Python file's spark.conf.get) and is NOT overridable per run.

-- 1) SQL-owned aggregation, published to the JOB-PASSED catalog/schema.
--    min_price is a RUN-TIME parameter: a plain default on the pipeline,
--    overridden per run from the job (Run now > parameters) -- no bundle
--    variable involved. Parameter values arrive as STRING -> CAST at use.
CREATE OR REFRESH MATERIALIZED VIEW
IDENTIFIER(:catalog || '.' || :schema || '.' || 'sales_agg_sql')
AS
SELECT
  :catalog                    AS param_catalog,
  :schema                     AS param_schema,
  :min_price                  AS param_min_price,
  month(o_orderdate)          AS order_month,
  count(*)                    AS order_count,
  round(sum(o_totalprice), 2) AS total_price
FROM IDENTIFIER('${catalog}.${schema}.sales_source')
WHERE o_totalprice >= CAST(:min_price AS DECIMAL(10,2))
GROUP BY ALL;

-- 2) Wrapper: republishes the PYTHON aggregation (sales_agg_py_base, which
--    sits in the configuration schema) into the JOB-PASSED catalog/schema,
--    so the Python output also follows the job's parameters.
CREATE OR REFRESH MATERIALIZED VIEW
IDENTIFIER(:catalog || '.' || :schema || '.' || 'sales_agg_py')
AS
SELECT
  :catalog AS param_catalog,
  :schema  AS param_schema,
  order_month,
  order_count,
  total_price
FROM IDENTIFIER('${catalog}.${schema}.sales_agg_py_base');
