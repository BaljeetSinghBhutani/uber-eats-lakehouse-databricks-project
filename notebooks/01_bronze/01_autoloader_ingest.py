# Databricks notebook source
# COMMAND ----------
from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "ue_marketplace_lakehouse_dev", "Unity Catalog catalog")
catalog = dbutils.widgets.get("catalog")


landing_root = f"/Volumes/{catalog}/bronze/landing_volume"
checkpoint_root = f"/Volumes/{catalog}/bronze/checkpoint_volume"
schema_root =f"/Volumes/{catalog}/bronze/schema_volume"


json_datasets = [
    "orders",
    "order_events",
    "order_items",
    "refunds",
    "ratings",
    "courier_locations",
    "support_tickets",
    "merchant_snapshots",
    "customer_snapshots",
    "courier_snapshots",
    "menu_item_snapshots",
    
]

csv_datasets = ["payments"]


# COMMAND ----------
def ingest_json_dataset(dataset_name: str) -> None:
    
    source_path = f"{landing_root}/{dataset_name}"
    target_table = f"{catalog}.bronze.{dataset_name}_raw"
    checkpoint_path = f"{checkpoint_root}/autoloader/{dataset_name}"
    schema_path = f"{schema_root}/autoloader/{dataset_name}"


    raw_df = (
        spark.readStream.format("cloudFiles")
            .option("cloudFiles.format", "json")
            .option("cloudFiles.schemaLocation", schema_path)
            .option("cloudFiles.inferColumnTypes", "true")
            .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
            .option("rescuedDataColumn", "_rescued_data")
            .load(source_path)
            .withColumn("_ingest_ts", F.current_timestamp())
            .withColumn("_source_file", F.col("_metadata.file_path"))
            .withColumn("_source_dataset", F.lit(dataset_name))            
    )
    
    (
        raw_df.writeStream.option("checkpointLocation", checkpoint_path)
        .trigger(availableNow=True)
        .toTable(target_table)
        
    )



def ingest_csv_dataset(dataset_name: str) -> None:
    
    source_path = f"{landing_root}/{dataset_name}"
    target_table = f"{catalog}.bronze.{dataset_name}_raw"
    checkpoint_path = f"{checkpoint_root}/autoloader/{dataset_name}"
    schema_path = f"{schema_root}/autoloader/{dataset_name}"


    raw_df = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("cloudFiles.schemaLocation", schema_path)
        .option("cloudFiles.inferColumnTypes", "true")
        .option("header", "true")
        .option("rescuedDataColumn", "_rescued_data")
        .load(source_path)
        .withColumn("_ingest_ts", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_source_dataset", F.lit(dataset_name))   
    )
    
    (
       raw_df.writeStream.option("checkpointLocation", checkpoint_path)
       .trigger(availableNow=True)
       .toTable(target_table)
          
    ) 

# COMMAND ----------

for datasets in json_datasets:
    ingest_json_dataset(datasets)
    
    
    
    
for dataset in csv_datasets:
    ingest_csv_dataset(dataset)

# COMMAND ----------


display(
    spark.sql(
        f"""
SELECT table_schema, table_name 
from {catalog}.information_schema.tables 
where table_schema = 'bronze'
order by table_name
"""
    )
)

