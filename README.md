# Openflow Credit Chargeback

Attribute Snowflake Openflow compute credits to individual runtimes and connectors.

## What's Included

| File | Description |
|---|---|
| `setup.sql` | Creates all SQL views, tables, and stored procedures |
| `streamlit_app.py` | Streamlit in Snowflake (SiS) dashboard application |
| `environment.yml` | Python dependencies for the Streamlit app |

## Prerequisites

- **SNOWFLAKE.ACCOUNT_USAGE** access (`OPENFLOW_USAGE_HISTORY`, `METERING_HISTORY`)
- **Event table** access (for SPCS runtime and connector-level attribution)
- A warehouse, database, and schema with `CREATE VIEW/TABLE/PROCEDURE/STREAMLIT` privileges

To find your event table:
```sql
SHOW OPENFLOW DATA PLANE INTEGRATIONS;
DESCRIBE INTEGRATION <integration_name>;
-- Look for the EVENT_TABLE property
```

## Setup

### 1. Configure and run the SQL model

Open `setup.sql` and set the three variables at the top:

```sql
SET target_database = 'MY_DATABASE';
SET target_schema   = 'CHARGEBACK';
SET event_table     = 'MY_DATABASE.MY_SCHEMA.EVENTS';
```

Then run the entire script in a Snowflake worksheet.

### 2. Populate the runtime mapping

```sql
CALL REFRESH_RUNTIME_POOL_MAPPING();
```

This auto-discovers SPCS runtimes from telemetry and populates the `RUNTIME_POOL_MAPPING` table. Optionally set `team_owner` and `description` columns for chargeback grouping.

### 3. Deploy the Streamlit app

```sql
-- Create a stage for the app files
CREATE STAGE IF NOT EXISTS STREAMLIT_STAGE DIRECTORY = (ENABLE = TRUE);

-- Upload files (run from SnowSQL or Snowflake CLI)
PUT file:///path/to/streamlit_app.py @STREAMLIT_STAGE/openflow_chargeback/ OVERWRITE=TRUE AUTO_COMPRESS=FALSE;
PUT file:///path/to/environment.yml @STREAMLIT_STAGE/openflow_chargeback/ OVERWRITE=TRUE AUTO_COMPRESS=FALSE;

-- Create the Streamlit app
CREATE STREAMLIT OPENFLOW_CHARGEBACK
    ROOT_LOCATION = '@STREAMLIT_STAGE/openflow_chargeback/'
    MAIN_FILE = 'streamlit_app.py'
    QUERY_WAREHOUSE = '<YOUR_WAREHOUSE>'
    TITLE = 'Openflow Credit Chargeback';
```

### 4. Open the app

Navigate to **Snowsight > Streamlit** and open "Openflow Credit Chargeback". The app auto-discovers your event tables and warehouses — no hardcoded configuration needed.

## Dashboard Pages

| Page | Description |
|---|---|
| **Overview** | Total credits, daily trends, pool breakdown, top runtimes |
| **Runtime Attribution** | Per-runtime credit split (BYOC direct, SPCS node-weighted), hourly node chart |
| **Connector Attribution** | Per-connector credits using weighted composite or data volume models |
| **Reconciliation** | Pool vs. attributed credit drift, BYOC verification, control pool overhead |

## SQL Objects Created

| Object | Type | Description |
|---|---|---|
| `RUNTIME_POOL_MAPPING` | Table | Maps runtimes to SPCS pool size tiers |
| `RUNTIME_SIZE_DISCOVERY` | View | Auto-discovers runtime sizes from telemetry |
| `SPCS_RUNTIME_HOURS` | View | Hourly runtime activity with node counts |
| `SPCS_RUNTIME_CREDITS` | View | Node-weighted SPCS credit attribution |
| `SPCS_RUNTIME_CPU_SHARE` | View | CPU-weighted share (for advanced use) |
| `BYOC_RUNTIME_CREDITS` | View | Direct BYOC runtime credits |
| `RUNTIME_CREDITS` | View | Unified BYOC + SPCS runtime credits |
| `CONNECTOR_RESOURCE_USAGE` | View | Connector-level resource metrics |
| `CONNECTOR_CREDITS_BY_VOLUME` | View | Volume-based connector attribution |
| `CONNECTOR_CREDITS_BY_THROUGHPUT` | View | Throughput-based connector attribution |
| `CONNECTOR_CREDITS_WEIGHTED` | View | Weighted composite connector attribution |
| `RECONCILIATION_CONNECTOR_VS_RUNTIME` | View | Connector-to-runtime drift check |
| `RECONCILIATION_POOL_VS_RUNTIME` | View | Pool-to-runtime drift check |
| `REFRESH_RUNTIME_POOL_MAPPING` | Procedure | Auto-populates runtime mapping |

## Attribution Models

**Runtime Attribution (SPCS):** Credits are split proportionally by node count per pool per hour. A runtime with 2 nodes gets 2x the share of a single-node runtime in the same pool.

**Connector Attribution:**
- **Weighted Composite** (default): 55% bytes (received + sent) + 45% processing time
- **Data Volume**: Proportional to bytes received + sent
