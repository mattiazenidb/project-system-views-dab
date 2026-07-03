# Databricks notebook source
# MAGIC %md
# MAGIC # Create project-scoped system-table views
# MAGIC
# MAGIC For every table under the `system` catalog, this notebook creates a view in
# MAGIC `<catalog_name>.<target_schema>`. Where the source system table exposes a
# MAGIC `workspace_id` column, the view is filtered to only the workspace IDs the
# MAGIC project team handles. Tables **without** a `workspace_id` column are
# MAGIC **skipped** to preserve per-project isolation — except a small allowlist of
# MAGIC harmless account-wide reference tables (price lists, node types), which are
# MAGIC exposed unfiltered. If a skipped table has a leftover view from a previous
# MAGIC run, it is dropped so re-runs converge. Internal system schemas/tables
# MAGIC whose name starts with `__` (e.g. `__internal_logging`) are excluded
# MAGIC entirely.
# MAGIC
# MAGIC Views are named `<source_schema>__<source_table>` (e.g. `billing__usage`,
# MAGIC `access__audit`, `lakeflow__jobs`) so the multi-schema system namespace is
# MAGIC flattened into the single target schema without collisions.

# COMMAND ----------

dbutils.widgets.text("catalog_name", "")
dbutils.widgets.text("workspace_ids", "")
dbutils.widgets.text("target_schema", "system")

catalog_name = dbutils.widgets.get("catalog_name").strip()
workspace_ids_raw = dbutils.widgets.get("workspace_ids").strip()
target_schema = dbutils.widgets.get("target_schema").strip() or "system"

if not catalog_name:
    raise ValueError("catalog_name is required")
if not workspace_ids_raw:
    raise ValueError("workspace_ids is required")

# Parse and validate workspace IDs (must be numeric BIGINT literals).
# Accept comma / semicolon / whitespace as separators.
import re
workspace_ids = [w for w in re.split(r"[,;\s]+", workspace_ids_raw) if w]
for w in workspace_ids:
    if not w.isdigit():
        raise ValueError(f"workspace_ids must be a comma-separated list of numeric IDs; got: {w!r}")
if not workspace_ids:
    raise ValueError("workspace_ids resolved to an empty list")

workspace_id_list = ", ".join(workspace_ids)
print(f"Catalog        : {catalog_name}")
print(f"Target schema  : {target_schema}")
print(f"Workspace IDs  : {workspace_id_list}")

# COMMAND ----------

# Tables that have no workspace_id column but are safe account-wide reference
# data — keep these unfiltered. Any OTHER table without workspace_id is skipped
# (and any leftover view dropped) to preserve per-project workspace isolation.
UNFILTERED_ALLOWLIST = {
    ("billing", "list_prices"),
    ("compute", "node_types"),
}

# COMMAND ----------

# Ensure the target schema exists (idempotent; the DAB also declares it).
spark.sql(f"CREATE SCHEMA IF NOT EXISTS `{catalog_name}`.`{target_schema}`")

# Drop any previously-created views whose name starts with "__" — internal
# system schemas (e.g. __internal_logging) are intentionally excluded, so clean
# up leftovers from earlier runs.
leftover_internal = spark.sql(f"""
    SELECT table_name
    FROM `{catalog_name}`.information_schema.tables
    WHERE table_schema = '{target_schema}'
      AND left(table_name, 2) = '__'
""").collect()
for r in leftover_internal:
    spark.sql(f"DROP VIEW IF EXISTS `{catalog_name}`.`{target_schema}`.`{r.table_name}`")
    print(f"  DROP (internal) {r.table_name}")

# COMMAND ----------

# Enumerate every table under the system catalog (excluding information_schema).
tables = spark.sql("""
    SELECT table_schema, table_name
    FROM system.information_schema.tables
    WHERE table_catalog = 'system'
      AND table_schema <> 'information_schema'
      AND left(table_schema, 2) <> '__'
      AND left(table_name, 2) <> '__'
    ORDER BY table_schema, table_name
""").collect()

# Identify which of those tables have a workspace_id column.
ws_rows = spark.sql("""
    SELECT DISTINCT table_schema, table_name
    FROM system.information_schema.columns
    WHERE table_catalog = 'system'
      AND lower(column_name) = 'workspace_id'
""").collect()
tables_with_workspace_id = {(r.table_schema, r.table_name) for r in ws_rows}

print(f"Found {len(tables)} system tables "
      f"({len(tables_with_workspace_id)} with a workspace_id column).")

# COMMAND ----------

created, filtered_count, skipped = 0, 0, []

for row in tables:
    src_schema = row.table_schema
    src_table = row.table_name
    source = f"system.`{src_schema}`.`{src_table}`"

    view_name = f"{src_schema}__{src_table}"
    target = f"`{catalog_name}`.`{target_schema}`.`{view_name}`"

    has_ws = (src_schema, src_table) in tables_with_workspace_id
    allowlisted = (src_schema, src_table) in UNFILTERED_ALLOWLIST

    # No workspace_id and not an allowlisted reference table: skip for isolation,
    # and drop any leftover view from a previous run so re-runs converge.
    if not has_ws and not allowlisted:
        try:
            spark.sql(f"DROP VIEW IF EXISTS {target}")
        except Exception:  # noqa: BLE001
            pass
        skipped.append((view_name, "no workspace_id column — skipped for isolation"))
        print(f"  SKIP {view_name:<55} no workspace_id column")
        continue

    where_clause = f"\n    WHERE workspace_id IN ({workspace_id_list})" if has_ws else ""
    ddl = f"CREATE OR REPLACE VIEW {target} AS\n    SELECT * FROM {source}{where_clause}"

    try:
        spark.sql(ddl)
        created += 1
        filtered_count += 1 if has_ws else 0
        print(f"  OK   {view_name:<55} filtered={has_ws}")
    except Exception as e:  # noqa: BLE001 - continue past tables not enabled / not accessible
        skipped.append((view_name, str(e).splitlines()[0]))
        print(f"  SKIP {view_name:<55} {str(e).splitlines()[0]}")

# COMMAND ----------

print("=" * 70)
print(f"Views created/updated : {created}")
print(f"  ...workspace-filtered: {filtered_count}")
print(f"  ...unfiltered        : {created - filtered_count}")
print(f"Skipped               : {len(skipped)}")
for name, err in skipped:
    print(f"  - {name}: {err}")

if created == 0:
    raise RuntimeError(
        "No views were created. Check that the principal running this job has "
        "SELECT on the system tables and CREATE on the target catalog/schema."
    )
