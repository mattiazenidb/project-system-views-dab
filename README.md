# project-system-views

A Databricks Asset Bundle the central team runs for **every new project**. Given a
project's catalog and the workspace IDs that project team handles, it:

1. Creates a schema called `system` inside the project catalog.
2. Creates one view per Databricks system table inside that schema.
3. Filters each view to **only** the project's workspaces (where the source
   system table has a `workspace_id` column).

## Inputs

| Variable        | Meaning                                                        |
|-----------------|---------------------------------------------------------------|
| `catalog_name`  | The Unity Catalog catalog created for the project.            |
| `workspace_ids` | Comma-separated numeric workspace IDs the project team handles.|
| `target_schema` | Schema name for the views (default: `system`).               |

## Usage

Pass the variables via environment variables. **Do not use `--var` for
`workspace_ids`** — the CLI splits `--var` values on commas, which would break
the comma-separated list. Env vars (`BUNDLE_VAR_<name>`) are not split.

```bash
export BUNDLE_VAR_catalog_name=acme_project
export BUNDLE_VAR_workspace_ids="1234567890123456,2345678901234567"

# Deploy the schema + job into the workspace
databricks bundle deploy -t prod

# Run the job to (re)create the views
databricks bundle run create_system_views -t prod
```

Fill in the `workspace.host` values in `databricks.yml` (or use a CLI profile
with `-p <profile>`). The notebook accepts commas, semicolons, or whitespace as
the separator between workspace IDs.

## How it works

Views are created dynamically by querying `system.information_schema`, so the
bundle automatically picks up **new system tables** as Databricks adds them —
just re-run the job. Views are named `<source_schema>__<source_table>`, e.g.:

- `system.billing.usage`  → `<catalog>.system.billing__usage` (filtered)
- `system.access.audit`   → `<catalog>.system.access__audit` (filtered)
- `system.lakeflow.jobs`  → `<catalog>.system.lakeflow__jobs` (filtered)
- `system.billing.list_prices` → `<catalog>.system.billing__list_prices` (unfiltered — allowlisted reference data)

Tables **without** a `workspace_id` column are **skipped** to preserve
per-project workspace isolation, except a small allowlist of harmless
account-wide reference tables that are exposed unfiltered (`billing.list_prices`,
`compute.node_types`). Edit `UNFILTERED_ALLOWLIST` in the notebook to adjust.
Skipped tables that have a leftover view from a previous run are dropped, so
re-runs converge. Internal system schemas/tables whose name starts with `__`
(e.g. `__internal_logging`) are excluded entirely.

## Prerequisites / permissions

The principal running the job needs:

- `SELECT` on the `system` catalog tables (and each system schema must be
  **enabled** in the metastore — disabled schemas are skipped, not failed).
- `USE CATALOG` + `CREATE SCHEMA` / `CREATE TABLE` (view) on the project catalog.

The job runs on **serverless** compute. If serverless is not enabled, replace
the `create_views` task's compute with a small single-node `job_clusters` block.

## Re-running

A monthly schedule (1st of the month, 06:00 Europe/Rome) is included but
**paused** by default — enable it if you want views to refresh automatically as
new system tables appear. Views are `CREATE OR REPLACE`, so re-running is safe
and idempotent.
