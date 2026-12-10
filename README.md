# Openflow Credit Chargeback

Attribute Snowflake Openflow compute credits to individual runtimes and connectors.

Works with gen 1 and gen 2 deployments, runtimes, and connectors. Compute pools are matched by suffix
(`_SMALL`, `_MEDIUM`, `_LARGE`, `_CONTROL_POOL`), so both `INTERNAL_OPENFLOW_0_*` and per-deployment
`OPENFLOW_<id>_*` pool names are supported.

> Results are estimates. Snowflake does not provide official per-runtime attribution for Snowflake
> deployments, because runtimes of the same size share a compute pool. BYOC runtime credits come directly
> from `OPENFLOW_USAGE_HISTORY` and are exact.

## What's Included

| File | Description |
|---|---|
| `streamlit_app.py` | Streamlit in Snowflake (SiS) dashboard application |
| `environment.yml` | Python dependencies for the Streamlit app |

The app is self-contained: it reads `SNOWFLAKE.ACCOUNT_USAGE` and the Openflow event table directly.
No tables, views, or procedures need to be created.

## Prerequisites

- A warehouse, and a database/schema where you can create a stage and a Streamlit app
- The Streamlit app runs with **owner's rights**, so the role that owns the app needs:
  - Access to `SNOWFLAKE.ACCOUNT_USAGE` (`OPENFLOW_USAGE_HISTORY`, `METERING_HISTORY`)
  - `SELECT` on the Openflow event table, plus `USAGE` on its database and schema

  Without event table access, only pool-level totals are shown; runtime and connector attribution will be empty.

To find your event table:
```sql
-- gen 2 deployments
SHOW OPENFLOW DEPLOYMENTS;
SHOW PARAMETERS LIKE 'EVENT_TABLE' IN OPENFLOW DEPLOYMENT <deployment_name>;

-- gen 1 deployments
SHOW OPENFLOW DATA PLANE INTEGRATIONS;
DESCRIBE INTEGRATION <integration_name>;
-- Look for the EVENT_TABLE property
```

Example grants for the app owner role:
```sql
GRANT IMPORTED PRIVILEGES ON DATABASE SNOWFLAKE TO ROLE <app_owner_role>;
GRANT USAGE ON DATABASE <event_db> TO ROLE <app_owner_role>;
GRANT USAGE ON SCHEMA <event_db>.<event_schema> TO ROLE <app_owner_role>;
GRANT SELECT ON EVENT TABLE <event_db>.<event_schema>.<event_table> TO ROLE <app_owner_role>;
```

## Deploy the Streamlit app

```sql
USE SCHEMA <your_db>.<your_schema>;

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

Then open **Snowsight > Projects > Streamlit > Openflow Credit Chargeback**. The app auto-discovers your
event table (gen 2 deployments first, then gen 1 integrations, then the account `EVENT_TABLE` parameter)
and lets you pick the warehouse and date range in the sidebar. Data is cached for one hour.

## Dashboard Pages

| Page | Description |
|---|---|
| **Overview** | Total credits, BYOC vs SPCS runtime / control / other pools, daily trends, top runtimes |
| **Runtime Attribution** | Per-runtime credits (BYOC direct, SPCS vCPU-weighted), hourly node chart, size tier discovery |
| **Connector Attribution** | Per-connector credits using Weighted Composite or Data Volume models |

## Attribution Models

**Runtime Attribution (SPCS):** Hourly credits for each pool size class are split across runtimes by vCPU
weight (cores x nodes), so tiers that share a pool (S1/S2/S3 on SMALL, M4/M6 on MEDIUM) are weighted
correctly. Control pools and any other pools (e.g. `*_RUNTIME`) are shown on the Overview page and are not
attributed to runtimes.

**Connector identification:** gen 2 connectors are the level-0 process group carrying `connectorName`
(reported by the connector's SQL object name); gen 1 connectors are level-1 process groups.

**Connector Attribution:** each runtime's hourly credits are split across its connectors:
- **Weighted Composite** (default): 55% share of bytes (received + sent) + 45% share of processing time.
  If either signal is zero for all connectors in that hour, the other counts 100%. In idle hours (runtime
  billed but no connector activity) the runtime's credits are split evenly across all connectors seen on that
  runtime in the selected period, so the full runtime cost is charged back.
- **Data Volume**: proportional to bytes received + sent only (CPU is ignored). In idle hours (runtime billed
  but no bytes moved) the runtime's credits are split evenly across all connectors seen on that runtime in the
  selected period.

*Example (both models):* a runtime costs 1 credit/hour for 7 days (168 credits) with connectors A, B and C.
Every day A is active for 2 hours and moves 900 MB (450 MB/hour); B is active for 1 hour (overlapping A's first
hour) and moves 100 MB; C is idle. A and B use equal processing time in their shared hour. Each day has 1 shared
hour, 1 A-only hour and 22 idle hours.

| Hour type (per day) | Weighted Composite | Data Volume |
|---|---|---|
| Shared hour (A 450 MB, B 100 MB) | A 0.675, B 0.325 | A 0.818, B 0.182 |
| A-only hour | A 1.0 | A 1.0 |
| 22 idle hours | 7.33 each to A, B, C | 7.33 each to A, B, C |
| **7-day total** | **A 63.06, B 53.61, C 51.33** | **A 64.06, B 52.61, C 51.33** |

Weighted shared hour: A = 0.55 x (450/550) + 0.45 x 0.5 = 0.675; B = 0.55 x (100/550) + 0.45 x 0.5 = 0.325.

Runtimes with no connectors at all in the selected period remain unattributed; this is noted on the
Connector Attribution page.
