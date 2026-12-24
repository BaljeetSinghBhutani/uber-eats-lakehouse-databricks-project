from __future__  import annotations

# from hashlib import sha256
# from typing import Iterable


def build_hash_expression(columns: list[str]) -> str:
    
    normalized = [f"coalesce(cast({column} as string), '<NULL>')" for column in columns]
    return f"sha2(concat_ws('||', {', '.join(normalized)}), 256)"
     

def scd2_staged_view_sql(
    source_table: str,
    natural_key: str,
    attribute_columns: list[str],
    effective_ts_column: str,
    staged_view_name: str,
) -> str:
    
    attribute_select = ",\n  ".join(attribute_columns)
    hash_expr = build_hash_expression(attribute_columns)
    
    return f"""
CREATE OR REPLACE TEMP VIEW {staged_view_name} AS 
WITH ranked_source AS (
    SELECT 
    {natural_key},
    {attribute_select},
    cast({effective_ts_column} AS timestamp) AS effective_ts,
    {hash_expr} AS hash_diff,
    row_number() OVER(
        PARTITION BY {natural_key}, cast({effective_ts_column} AS timestamp)
        ORDER BY _ingest_ts DESC
    ) AS rn
    FROM {source_table}
)
SELECT *
FROM ranked_source
where rn = 1
""".strip()



def scd2_merge_sql(
    target_table: str,
    staged_view_name: str,
    natural_key: str,
    attribute_columns: list[str],
    surrogate_key_column: str,
) -> str:
    
    insert_columns = [
        surrogate_key_column,
        natural_key,
        *attribute_columns,
        "valid_from",
        "valid_to",
        "is_current",
        "hash_diff",
        "created_at",
        "updated_at",
    ]
    
    insert_values = [
        "uuid()",
        f"s.{natural_key}",
        *[f"s.{column}" for column in attribute_columns],
        "s.effective_ts",
        "timestamp('9999-12-31 00:00:00')",
        "true",
        "s.hash_diff",
        "current_timestamp()",
        "current_timestamp()",
    ]
    insert_columns_sql = ", ".join(insert_columns)
    insert_values_sql = ", ".join(insert_values)
    
    return f"""
MERGE INTO {target_table} AS t
USING(
    SELECT 
     NULL AS merge_key,
     src.*
     FROM {staged_view_name} src
     INNER JOIN {target_table} current_t
     ON src.{natural_key} = current_t.{natural_key}
     AND current_t.is_current = true
     AND src.hash_diff <> current_t.hash_diff
     
     UNION ALL
     
     SELECT 
        src.{natural_key} AS merge_key,
        src.*
        FROM {staged_view_name} src
) AS s
ON t.{natural_key} = s.merge_key
AND t.is_current = true
WHEN MATCHED AND s.hash_diff <> t.hash_diff THEN UPDATE SET
    t.valid_to = s.effective_ts - INTERVAL 1 MICROSECOND,
    t.is_current = false,
    t.updated_at = current_timestamp()
WHEN NOT MATCHED THEN INSERT({insert_columns_sql})
VALUES ({insert_values_sql})
""".strip()
