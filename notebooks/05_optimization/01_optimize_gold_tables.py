# Databricks notebook source
dbutils.widgets.text("catalog", "ue_marketplace_lakehouse_dev", "Unity Catalog catalog")
catalog = dbutils.widgets.get("catalog")


optimization_statements = [
    
    f"ALTER TABLE {catalog}.gold.fact_order CLUSTER BY (order_date, city_id, merchant_id)",
    f"ALTER TABLE {catalog}.gold.fact_delivery CLUSTER BY (delivery_date, city_id, courier_id)",
    f"ALTER TABLE {catalog}.gold.fact_payment CLUSTER BY (payment_date, merchant_sk)",
    f"ALTER TABLE {catalog}.gold.agg_merchant_daily_performance CLUSTER BY (order_date, merchant_id)",
    
    f"OPTIMIZE {catalog}.gold.fact_order",
    f"OPTIMIZE {catalog}.gold.fact_delivery",
    f"OPTIMIZE {catalog}.gold.fact_payment",
    f"OPTIMIZE {catalog}.gold.agg_merchant_daily_performance",
    
    
    f"ALTER TABLE {catalog}.gold.fact_order ENABLE PREDICTIVE OPTIMIZATION",
    f"ALTER TABLE {catalog}.gold.fact_delivery ENABLE PREDICTIVE OPTIMIZATION",
    f"ALTER TABLE {catalog}.gold.agg_merchant_daily_performance ENABLE PREDICTIVE OPTIMIZATION",
    
    f"""
    
   ALTER TABLE {catalog}.gold.fact_order SET TBLPROPERTIES (
  'delta.columnMapping.mode' = 'name',
  'delta.enableIcebergCompatV2' = 'true',
  'delta.universalFormat.enabledFormats' = 'iceberg'
)
""",
    f"""
   ALTER TABLE {catalog}.gold.agg_merchant_daily_performance SET TBLPROPERTIES (
  'delta.columnMapping.mode' = 'name',
  'delta.enableIcebergCompatV2' = 'true',
  'delta.universalFormat.enabledFormats' = 'iceberg'
)
""",
    
]

# COMMAND ----------


for statement in optimization_statements:
    try:
        print(f"Running: {statement}")
        spark.sql(statement)
    except Exception as e:
        print(f"Skipped optimization statement because the workspace rejected it: {e}")



display(
    spark.sql(
        f"""
        
SELECT 'fact_order' AS table_name, count(*) AS rows FROM {catalog}.gold.fact_order
UNION ALL
SELECT 'fact_delivery' AS table_name, count(*) AS rows FROM {catalog}.gold.fact_delivery
UNION ALL
SELECT 'agg_merchant_daily_performance' AS table_name, count(*) AS rows
FROM {catalog}.gold.agg_merchant_daily_performance
"""   
    )
)