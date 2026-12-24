# Databricks notebook source

import sys
from pathlib import Path
from uuid import uuid4


from pyspark.sql import functions as F

dbutils.widgets.text("catalog", "ue_marketplace_lakehouse_dev", "Unity Catalog catalog")
dbutils.widgets.text("dq_scope", "silver", "silver, gold, or all")

catalog = dbutils.widgets.get("catalog")
dq_scope = dbutils.widgets.get("dq_scope")
if dq_scope not in {"silver", "gold", "all"}:
    raise ValueError(f"Invalid dq_scope: {dq_scope}")

run_id = f"dq_{uuid4().hex}"

workspace_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
workspace_file = Path(f"/Workspace{workspace_path}")
project_root = workspace_file.parents[2]



for candidate in [str(project_root), str(project_root / "src"), str(Path.cwd()), str(Path.cwd() / "src")]:
    if candidate not in sys.path:
        sys.path.append(candidate)
        


from uber_eats_lakehouse.data_quality import critical_rule_ids, marketplace_quality_rules


# COMMAND ----------
def table_exists(table_name: str) -> bool:
    try:
        spark.table(table_name).limit(1).count()
        return True
    except Exception:
        return False



def rule_in_scope(rule: dict[str, str]) -> bool:
    source_table = rule["source_table"]
    if dq_scope == "all":
        return True
    if dq_scope == "silver":
        return ".silver." in source_table
    if dq_scope == "gold":
        return ".gold." in source_table
    return True
 
# COMMAND ----------



rules = [rule for rule in marketplace_quality_rules(catalog) if rule_in_scope(rule)]
critical_rules = critical_rule_ids()
results = []
critical_failures = []


for rule in rules:
    if not table_exists(rule["source_table"]):
        results.append(
            {
                "run_id": run_id,
                "rule_id": rule["rule_id"],
                "source_table": rule["source_table"],
                "severity": rule["severity"],
                "description": rule["description"],
                "failed_record_count": -1,
                "status": "skipped_missing_table",
            }
        )
        continue
    
    failed_df = spark.sql(rule["failed_records_sql"])
    failed_count = failed_df.count()
    status = "passed" if failed_count == 0 else "failed"
    
    results.append(
        {
            "run_id": run_id,
            "rule_id": rule["rule_id"],
            "source_table": rule["source_table"],
            "severity": rule["severity"],
            "description": rule["description"],
            "failed_record_count": failed_count,
            "status": status, 
        }
    )
    
    if failed_count > 0:
        
        quarantined_df = (
            failed_df.withColumn("run_id", F.lit(run_id))
            .withColumn("rule_id", F.lit(rule["rule_id"]))
            .withColumn("source_table", F.lit(rule["source_table"]))
            .withColumn("severity", F.lit(rule["severity"]))
            .withColumn("failed_at", F.current_timestamp())
            .withColumn("source_record_json", F.to_json(F.struct(*[F.col(column) for column in failed_df.columns])))
            .select("run_id", "rule_id", "source_table", "severity", "failed_at", "source_record_json")            
        )
        quarantined_df.write.mode("append").saveAsTable(f"{catalog}.dq.dq_failed_records")
        
    if failed_count > 0 and rule["rule_id"] in critical_rules:
        critical_failures.append(rule["rule_id"])
        
        

# COMMAND ----------


if not results:
    raise ValueError(f"No data quality rules found for scope: {dq_scope}")

results_df = (
    spark.createDataFrame(results)
    .withColumn("checked_at", F.current_timestamp())
    .select(
        "run_id",
        "rule_id",
        "source_table",
        "severity",
        "description",
        "failed_record_count",
        "status",
        "checked_at",
        
    )
)

results_df.write.mode("append").saveAsTable(f"{catalog}.dq.dq_rule_results")

summary_df = spark.createDataFrame(
    [
        {
            "run_id": run_id,
            "dq_scope": dq_scope,
            "total_rules": len(results),
            "failed_rules": sum(1 for item in results if item["status"] == "failed"),
            "critical_failed_rules": len(critical_failures),
            "status": "failed" if critical_failures else "passed",
        }
    ]
).withColumn("started_at", F.current_timestamp()).withColumn("finished_at", F.current_timestamp())


summary_df.select(
    "run_id",
    "dq_scope",
    "started_at",
    "finished_at",
    "total_rules",
    "failed_rules",
    "critical_failed_rules",
    "status",
).write.mode("append").saveAsTable(f"{catalog}.dq.dq_run_summary")


display(results_df)


if critical_failures:
    raise Exception(f"Critical data quality rules failed: {', '.join(critical_failures)}")
    