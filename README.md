# Gaming Data Platform

A Dagster demo project showcasing multi-market gaming analytics with Sling ingestion, Databricks processing, dbt transformations, declarative automation, and schema change detection.

## Getting Started

### Install dependencies

```bash
uv sync
```

### Run Dagster

```bash
uv run dg dev
```

Open http://localhost:3000 in your browser.

### Validate definitions

```bash
uv run dg check defs    # verify all definitions load
uv run dg list defs     # list all assets, checks, schedules, sensors
```

## Architecture Overview

```
INGESTION (Sling, every 15 min)
├── gaming_raw/player_events
├── gaming_raw/transactions
├── gaming_raw/market_configs
└── gaming_raw/campaigns
        │
PROCESSING (Databricks, hourly cron + on_missing)
├── processed/player_activity_metrics    ← player_events
├── processed/revenue_by_market          ← transactions, market_configs
├── processed/campaign_attribution       ← campaigns, player_events
└── processed/player_lifetime_value      ← player_activity_metrics, revenue_by_market  (eager)
        │
STAGING (dbt views, eager automation)
├── staging/stg_player_metrics           ← player_activity_metrics
├── staging/stg_revenue                  ← revenue_by_market
└── staging/stg_campaign_performance     ← campaign_attribution
        │
MARTS (dbt tables)
├── marts/cfo_daily_report               ← stg_revenue, stg_player_metrics  (on_cron 5 AM)
├── marts/campaign_analytics             ← stg_campaign_performance, stg_player_metrics
└── marts/player_value_segmentation      ← stg_player_metrics, player_lifetime_value
```

## Project Structure

```
src/gaming_data_platform/
├── definitions.py                       # Entry point — loads all components from defs/
├── components/
│   └── scheduled_job_component.py       # Reusable schedule component
└── defs/
    ├── sling_ingestion/                 # Sling raw data ingestion
    │   ├── component.py                 # Custom Sling component (key flattening)
    │   ├── defs.yaml                    # Component instance config
    │   └── replication.yaml             # Sling stream definitions
    ├── databricks_pipelines/            # Databricks Spark processing
    │   ├── component.py                 # Custom component (4 assets, checks, automation)
    │   └── defs.yaml                    # Component instance config
    ├── dbt_analytics/                   # dbt project (staging + marts)
    │   ├── defs.yaml                    # DbtProjectComponent config
    │   └── gaming_analytics/            # dbt project root
    │       ├── dbt_project.yml
    │       ├── profiles.yml
    │       └── models/
    │           ├── staging/             # Views: schema.yml, sources.yml, *.sql
    │           └── marts/               # Tables: schema.yml, *.sql
    └── schedules/
        └── defs.yaml                    # Schedule instances (multi-document YAML)
```

Every subfolder under `defs/` is a **component instance** with its own `defs.yaml`. Dagster's `load_from_defs_folder` in `definitions.py` discovers them automatically.

## Guide: Building Each Component

### 1. Entry Point — `definitions.py`

The project uses Dagster's component system. The entire `definitions.py` is:

```python
from pathlib import Path
from dagster import definitions, load_from_defs_folder

@definitions
def defs():
    return load_from_defs_folder(path_within_project=Path(__file__).parent)
```

This walks the `defs/` directory tree, finds every `defs.yaml`, and instantiates the component class declared in each one.

### 2. Sling Ingestion Component

**Purpose:** Ingest raw tables from an operational PostgreSQL database into a data warehouse.

**Files:**
- `defs/sling_ingestion/component.py` — custom component class
- `defs/sling_ingestion/defs.yaml` — component instance
- `defs/sling_ingestion/replication.yaml` — Sling stream config

**How it works:**

The component subclasses `SlingReplicationCollectionComponent` from `dagster-sling` and overrides `get_asset_spec` to flatten asset keys. Sling generates keys like `["target", "gaming_raw", "player_events"]` by default — the override strips the `"target"` prefix so downstream components can reference `gaming_raw/player_events` directly.

```python
@dataclass
class GamingSlingComponent(SlingReplicationCollectionComponent):
    def get_asset_spec(self, stream_definition):
        base_spec = super().get_asset_spec(stream_definition)
        original_key = base_spec.key.path
        if len(original_key) >= 3 and original_key[0] == "target":
            return base_spec.replace_attributes(key=dg.AssetKey(list(original_key[1:])))
        return base_spec
```

The `replication.yaml` defines each stream with its sync mode, primary key, and Dagster metadata (group, description):

```yaml
streams:
  gaming_ops.player_events:
    mode: incremental
    primary_key: [event_id]
    update_key: event_timestamp
    object: "gaming_raw.player_events"
    meta:
      dagster:
        group: raw_ingestion
        description: "Player activity events across all markets"
```

**Key pattern:** Use `meta.dagster.group` on Sling streams so schedules can target them with `asset_selection: "group:raw_ingestion"`.

### 3. Databricks Processing Component

**Purpose:** Define Spark-based processing assets that replace legacy Scala cron jobs, with column metadata, daily partitions, automation conditions, and schema change checks.

**Files:**
- `defs/databricks_pipelines/component.py` — custom component class
- `defs/databricks_pipelines/defs.yaml` — component instance config

**Component attributes:**

| Attribute | Purpose |
|---|---|
| `databricks_host` | Databricks workspace URL |
| `warehouse_id` | SQL warehouse ID |
| `demo_mode` | When `true`, generates mock data instead of calling Databricks |
| `automation_cron` | Cron expression for root asset automation (e.g. `"0 * * * *"`) |
| `cascade_downstream` | When `true`, downstream assets use `AutomationCondition.eager()` |
| `partition_start_date` | Start date for daily partitions (e.g. `"2025-01-01"`) |

**Key patterns:**

**a) Column-level metadata** — Define `TableSchema` objects and attach them to both the asset definition (via `metadata`) and the `MaterializeResult`. This enables schema change checks to compare schemas between materializations.

```python
PLAYER_ACTIVITY_COLUMNS = dg.TableSchema(columns=[
    dg.TableColumn("player_id", type="bigint", description="Internal player identifier"),
    dg.TableColumn("market_id", type="int", description="Market identifier"),
    # ...
])

@dg.asset(
    metadata={"dagster/column_schema": PLAYER_ACTIVITY_COLUMNS},
    # ...
)
def player_activity_metrics(context):
    # ...
    return dg.MaterializeResult(
        metadata={"dagster/column_schema": PLAYER_ACTIVITY_COLUMNS, ...}
    )
```

**b) Daily partitions** — Add a `DailyPartitionsDefinition` to model the fact that each pipeline runs once per day. Access the partition key in the asset function via `context.partition_key`.

```python
partitions_def = dg.DailyPartitionsDefinition(start_date="2025-01-01")

@dg.asset(partitions_def=partitions_def, ...)
def player_activity_metrics(context):
    partition_key = context.partition_key
    context.log.info(f"Processing partition: {partition_key}")
```

**c) Automation conditions** — Replace rigid cron schedules with declarative conditions. Root assets use `on_cron | on_missing` (run on schedule, also backfill missing partitions). Downstream assets use `eager()` (run as soon as upstream materializes).

```python
root_automation = AutomationCondition.on_cron("0 * * * *") | AutomationCondition.on_missing()
downstream_automation = AutomationCondition.eager()
```

An `AutomationConditionSensorDefinition` must be added to evaluate these conditions:

```python
dg.AutomationConditionSensorDefinition(
    name="databricks_automation_sensor",
    target=dg.AssetSelection.groups("databricks_processing"),
)
```

**d) Schema change checks** — After defining all assets, call `build_column_schema_change_checks` and include the checks in the returned `Definitions`:

```python
schema_checks = dg.build_column_schema_change_checks(assets=all_assets)
return dg.Definitions(assets=all_assets, asset_checks=schema_checks, sensors=sensors)
```

**e) Demo mode** — Every asset function checks `demo_mode` and either generates realistic mock data or calls the real Databricks SDK. This makes the project runnable without any infrastructure.

### 4. dbt Analytics Component

**Purpose:** Transform processed data through staging views and mart tables using dbt, with column metadata and automation conditions configured in schema YAML.

**Files:**
- `defs/dbt_analytics/defs.yaml` — `DbtProjectComponent` config
- `gaming_analytics/dbt_project.yml` — dbt project config
- `gaming_analytics/profiles.yml` — dbt connection profile (DuckDB for demo)
- `gaming_analytics/models/staging/sources.yml` — source declarations
- `gaming_analytics/models/staging/schema.yml` — staging model metadata
- `gaming_analytics/models/marts/schema.yml` — mart model metadata

**The component instance is simple** — just point at the dbt project:

```yaml
type: dagster_dbt.DbtProjectComponent
attributes:
  project:
    project_dir: gaming_analytics
```

**Key patterns:**

**a) Source declarations** — `sources.yml` declares the upstream tables that Sling and Databricks produce. Dagster automatically creates dependency edges from these source references.

```yaml
sources:
  - name: gaming_raw
    tables:
      - name: player_events
  - name: processed
    tables:
      - name: player_activity_metrics
```

**b) Column metadata in schema.yml** — Include all columns with `description` and `data_type` for each model. These become visible in the Dagster UI asset catalog.

```yaml
models:
  - name: stg_player_metrics
    columns:
      - name: player_id
        description: "Internal player identifier"
        data_type: bigint
      - name: engagement_tier
        description: "Classification: highly_engaged, active, casual, at_risk"
        data_type: varchar
```

**c) Automation conditions via `config.meta.dagster`** — Use `config.meta.dagster.automation_condition` (not top-level `meta`) to set automation conditions on dbt models. If the model also needs `group` or `owners`, put everything under `config.meta.dagster` to avoid dbt's "duplicate meta key" error.

For eager (cascade from upstream):
```yaml
- name: stg_player_metrics
  config:
    meta:
      dagster:
        automation_condition:
          type: eager
```

For cron-based:
```yaml
- name: cfo_daily_report
  config:
    meta:
      dagster:
        group: executive_reporting
        owners: [team:finance-analytics]
        automation_condition:
          type: on_cron
          params:
            cron_schedule: "0 5 * * *"
```

**d) Group and ownership** — Assign groups and owners in `config.meta.dagster` alongside the automation condition. Groups are used by schedules and sensors for targeting.

### 5. Scheduled Job Component

**Purpose:** Create cron-triggered schedules that target assets by selection syntax (groups, keys, tags).

**File:** `components/scheduled_job_component.py`

This is a reusable component that creates a `define_asset_job` + `ScheduleDefinition` pair from three attributes:

```python
class ScheduledJobComponent(dg.Component, dg.Model, dg.Resolvable):
    job_name: str
    cron_schedule: str
    asset_selection: str   # e.g. "group:raw_ingestion", "key:marts/cfo_daily_report+"

    def build_defs(self, context):
        job = dg.define_asset_job(name=self.job_name, selection=self.asset_selection)
        schedule = dg.ScheduleDefinition(job=job, cron_schedule=self.cron_schedule)
        return dg.Definitions(schedules=[schedule], jobs=[job])
```

Instances are defined in `defs/schedules/defs.yaml` using YAML document separators (`---`) for multiple instances in one file:

```yaml
type: gaming_data_platform.components.scheduled_job_component.ScheduledJobComponent
attributes:
  job_name: "raw_data_ingestion"
  cron_schedule: "*/15 * * * *"
  asset_selection: "group:raw_ingestion"
---
type: gaming_data_platform.components.scheduled_job_component.ScheduledJobComponent
attributes:
  job_name: "campaign_analytics_refresh"
  cron_schedule: "0 */2 * * *"
  asset_selection: "key:marts/campaign_analytics+"
```

**When to use schedules vs automation conditions:** Use schedules for assets that don't support automation conditions (like Sling) or when you need a traditional job-based execution model. Use automation conditions when you want declarative, condition-based materialization that can react to upstream changes.

### 6. Writing a New Custom Component

To add a new component to this project:

1. **Create the component class** in `components/` or inline in a `defs/` subfolder:

```python
import dagster as dg

class MyComponent(dg.Component, dg.Model, dg.Resolvable):
    """Docstring shown in dg scaffold output."""
    some_config: str = "default"
    demo_mode: bool = False

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        @dg.asset(key=dg.AssetKey(["my_prefix", "my_asset"]), ...)
        def my_asset(context: dg.AssetExecutionContext):
            ...
        return dg.Definitions(assets=[my_asset])
```

2. **Create a `defs.yaml`** in a new `defs/` subfolder:

```yaml
type: gaming_data_platform.components.my_component.MyComponent
attributes:
  some_config: "value"
  demo_mode: true
```

3. **Register the component** — the `pyproject.toml` already registers all modules under `gaming_data_platform.components.*`:

```toml
[tool.dg.project]
registry_modules = ["gaming_data_platform.components.*"]
```

Components defined inline under `defs/` (like `databricks_pipelines/component.py`) are discovered automatically without registration.

4. **Validate:**

```bash
uv run dg check defs
uv run dg list defs
```

## Key Dependencies

| Package | Purpose |
|---|---|
| `dagster` | Core orchestration framework |
| `dagster-dbt` | dbt project integration component |
| `dagster-sling` | Sling replication integration component |
| `dbt-core` | dbt transformation engine |
| `dbt-duckdb` | DuckDB adapter for local dbt execution |
