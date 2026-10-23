--------------------------------------------------------------------------------
-- OPENFLOW CREDIT ATTRIBUTION & CHARGEBACK MODEL v3
--
-- This script creates views, a mapping table, and a stored procedure that
-- enable Openflow customers to:
--   1. Attribute SPCS compute pool credits to individual runtimes
--   2. Attribute BYOC runtime credits to individual runtimes (direct)
--   3. Attribute runtime credits to individual connectors (process groups)
--      using three attribution models:
--        a) Data Volume (bytes sent + received)
--        b) Throughput (flowfiles transferred)
--        c) Weighted Composite (55% bytes + 45% processing time)
--   4. Reconcile attributed credits against actuals
--   5. Auto-populate runtime-to-pool mapping from telemetry
--
-- PREREQUISITES:
--   - Access to SNOWFLAKE.ACCOUNT_USAGE.OPENFLOW_USAGE_HISTORY (BYOC)
--   - Access to SNOWFLAKE.ACCOUNT_USAGE.METERING_HISTORY (SPCS)
--   - Access to your event table (default: account-level EVENT_TABLE param)
--   - A database/schema with CREATE VIEW, CREATE TABLE, CREATE PROCEDURE
--
-- SETUP:
--   1. Set the three variables below to match your environment
--   2. Run this entire script
--   3. Run: CALL <your_schema>.REFRESH_RUNTIME_POOL_MAPPING();
--   4. Optionally update team_owner/description in RUNTIME_POOL_MAPPING
--
-- TELEMETRY SCHEMA REFERENCE:
--   Resource Attributes:
--     k8s.namespace.name        - Runtime namespace (e.g., 'runtime-pg-dev')
--     k8s.pod.name              - Pod name
--     k8s.container.name        - Container name (e.g., 'pg-dev-server')
--     openflow.dataplane.id     - Deployment UUID
--     cloud.service.provider    - 'snowflake' for SPCS deployments
--
--   Process Group Record Attributes:
--     id, name, type ('process-group'), tree.level (1 = top-level connector)
--
--   Key Metrics:
--     cores.available                    - vCPUs per runtime (1/4/8)
--     container.cpu.usage                - Per-pod CPU (0.0 to 1.0)
--     processgroup.bytes.received/sent   - Bytes in/out
--     processgroup.time.processing       - Processing time (nanoseconds)
--     processgroup.flowfiles.transferred - FlowFiles transferred
--------------------------------------------------------------------------------

-- ============================================================================
-- SETUP: Configure these three variables for your environment
-- ============================================================================
-- 1. The database.schema where objects will be created:
SET target_database = 'YOUR_DATABASE';
SET target_schema   = 'YOUR_SCHEMA';

-- 2. Your event table (fully qualified):
SET event_table = 'YOUR_DATABASE.YOUR_SCHEMA.EVENTS';
-- To find your event table, run: SHOW OPENFLOW DATA PLANE INTEGRATIONS;
-- Then: DESCRIBE INTEGRATION <integration_name>; and look for EVENT_TABLE.

-- ============================================================================
-- Create schema if needed, then switch context
-- ============================================================================
CREATE DATABASE IF NOT EXISTS IDENTIFIER($target_database);
CREATE SCHEMA IF NOT EXISTS IDENTIFIER($target_database || '.' || $target_schema);
USE SCHEMA IDENTIFIER($target_database || '.' || $target_schema);


-- ============================================================================
-- RUNTIME_POOL_MAPPING (SPCS only)
--
-- Maps each Openflow runtime to its SPCS compute pool size tier.
-- Auto-populated by REFRESH_RUNTIME_POOL_MAPPING procedure.
--
-- Pool names from METERING_HISTORY:
--   INTERNAL_OPENFLOW_0_SMALL   (1 vCPU,  4 GB)
--   INTERNAL_OPENFLOW_0_MEDIUM  (4 vCPU, 16 GB)
--   INTERNAL_OPENFLOW_0_LARGE   (8 vCPU, 32 GB)
--
-- The CONTROL pool (INTERNAL_OPENFLOW_0_CONTROL_POOL) is infrastructure
-- overhead and is NOT attributed to runtimes.
-- ============================================================================
CREATE TABLE IF NOT EXISTS RUNTIME_POOL_MAPPING (
    runtime_key    VARCHAR    COMMENT 'Runtime key (e.g., pg-dev from runtime-pg-dev)',
    data_plane_id  VARCHAR    COMMENT 'Openflow dataplane UUID',
    pool_name      VARCHAR    COMMENT 'Compute pool name (e.g., INTERNAL_OPENFLOW_0_SMALL)',
    runtime_size   VARCHAR    COMMENT 'Size tier: SMALL, MEDIUM, or LARGE',
    last_seen      TIMESTAMP_NTZ COMMENT 'Last telemetry timestamp for this runtime',
    team_owner     VARCHAR    COMMENT 'Team that owns this runtime (for chargeback)',
    description    VARCHAR    COMMENT 'Optional description'
)
COMMENT = 'Maps Openflow runtimes to their SPCS compute pool size tier for credit attribution';


-- ============================================================================
-- STEP 0: RUNTIME SIZE DISCOVERY (SPCS only)
-- ============================================================================
CREATE OR REPLACE VIEW RUNTIME_SIZE_DISCOVERY
COMMENT = 'Auto-discovers Openflow runtime sizes from cores.available telemetry for SPCS pool mapping'
AS
SELECT
    REPLACE(resource_attributes:"k8s.namespace.name"::STRING, 'runtime-', '')
                                                                 AS runtime_key,
    resource_attributes:"openflow.dataplane.id"::STRING          AS data_plane_id,
    MAX(value::NUMBER)                                           AS max_cores,
    CASE MAX(value::NUMBER)
        WHEN 1 THEN 'SMALL'
        WHEN 4 THEN 'MEDIUM'
        WHEN 8 THEN 'LARGE'
        ELSE 'UNKNOWN'
    END                                                          AS runtime_size,
    CASE MAX(value::NUMBER)
        WHEN 1 THEN 'INTERNAL_OPENFLOW_0_SMALL'
        WHEN 4 THEN 'INTERNAL_OPENFLOW_0_MEDIUM'
        WHEN 8 THEN 'INTERNAL_OPENFLOW_0_LARGE'
        ELSE 'UNKNOWN'
    END                                                          AS inferred_pool_name,
    MAX(timestamp)                                               AS last_seen
FROM IDENTIFIER($event_table)
WHERE record_type = 'METRIC'
  AND record:"metric":"name"::STRING = 'cores.available'
  AND resource_attributes:"k8s.namespace.name"::STRING ILIKE 'runtime-%'
  AND resource_attributes:"cloud.service.provider"::STRING = 'snowflake'
GROUP BY 1, 2;


-- ============================================================================
-- REFRESH_RUNTIME_POOL_MAPPING procedure
-- ============================================================================
CREATE OR REPLACE PROCEDURE REFRESH_RUNTIME_POOL_MAPPING()
RETURNS VARCHAR
LANGUAGE SQL
EXECUTE AS CALLER
AS
BEGIN
    MERGE INTO RUNTIME_POOL_MAPPING tgt
    USING (
        SELECT runtime_key, data_plane_id, inferred_pool_name, runtime_size, last_seen
        FROM RUNTIME_SIZE_DISCOVERY
        WHERE inferred_pool_name != 'UNKNOWN'
    ) src
    ON tgt.runtime_key = src.runtime_key AND tgt.data_plane_id = src.data_plane_id
    WHEN MATCHED THEN UPDATE SET
        tgt.pool_name     = src.inferred_pool_name,
        tgt.runtime_size  = src.runtime_size,
        tgt.last_seen     = src.last_seen
    WHEN NOT MATCHED THEN INSERT
        (runtime_key, data_plane_id, pool_name, runtime_size, last_seen)
    VALUES
        (src.runtime_key, src.data_plane_id, src.inferred_pool_name, src.runtime_size, src.last_seen);

    RETURN 'RUNTIME_POOL_MAPPING refreshed successfully';
END;


-- ============================================================================
-- STEP 1a: BYOC RUNTIME CREDITS (Direct)
-- ============================================================================
CREATE OR REPLACE VIEW BYOC_RUNTIME_CREDITS
COMMENT = 'BYOC runtime-level credits from OPENFLOW_USAGE_HISTORY'
AS
SELECT
    DATE_TRUNC('hour', CONVERT_TIMEZONE('UTC', start_time)) AS hour,
    data_plane_id,
    'BYOC'                             AS data_plane_type,
    runtime_key,
    runtime_credits_used               AS credits
FROM SNOWFLAKE.ACCOUNT_USAGE.OPENFLOW_USAGE_HISTORY
WHERE data_plane_type = 'BYOC';


-- ============================================================================
-- STEP 1b-i: SPCS RUNTIME HOURS (time-based attribution)
-- ============================================================================
CREATE OR REPLACE VIEW SPCS_RUNTIME_HOURS
COMMENT = 'Per-runtime hourly activity and node count detection for SPCS node-weighted credit splitting'
AS
SELECT
    DATE_TRUNC('hour', timestamp)                                              AS hour,
    REPLACE(resource_attributes:"k8s.namespace.name"::STRING, 'runtime-', '')  AS runtime_key,
    resource_attributes:"openflow.dataplane.id"::STRING                        AS data_plane_id,
    MAX(value::NUMBER)                                                         AS cores,
    COUNT(DISTINCT resource_attributes:"k8s.pod.name"::STRING)                 AS node_count,
    CASE MAX(value::NUMBER)
        WHEN 1 THEN 'INTERNAL_OPENFLOW_0_SMALL'
        WHEN 4 THEN 'INTERNAL_OPENFLOW_0_MEDIUM'
        WHEN 8 THEN 'INTERNAL_OPENFLOW_0_LARGE'
        ELSE 'UNKNOWN'
    END                                                                        AS pool_name,
    CASE MAX(value::NUMBER)
        WHEN 1 THEN 'SMALL' WHEN 4 THEN 'MEDIUM' WHEN 8 THEN 'LARGE' ELSE 'UNKNOWN'
    END                                                                        AS runtime_size
FROM IDENTIFIER($event_table)
WHERE record_type = 'METRIC'
  AND record:"metric":"name"::STRING = 'cores.available'
  AND resource_attributes:"k8s.namespace.name"::STRING ILIKE 'runtime-%'
  AND resource_attributes:"cloud.service.provider"::STRING = 'snowflake'
GROUP BY 1, 2, 3;


-- ============================================================================
-- STEP 1b-ii: SPCS RUNTIME CREDITS (node-weighted share)
-- ============================================================================
CREATE OR REPLACE VIEW SPCS_RUNTIME_CREDITS
COMMENT = 'SPCS runtime-level credits split by node count (multi-node aware) per pool per hour'
AS
WITH nodes_per_pool AS (
    SELECT
        hour,
        pool_name,
        SUM(node_count) AS total_nodes
    FROM SPCS_RUNTIME_HOURS
    WHERE pool_name != 'UNKNOWN'
    GROUP BY 1, 2
)
SELECT
    rh.hour,
    rh.data_plane_id,
    'SNOWFLAKE'                                                  AS data_plane_type,
    rh.runtime_key,
    rh.pool_name,
    rh.runtime_size,
    rh.node_count,
    npp.total_nodes                                              AS pool_total_nodes,
    mh.credits_used                                              AS pool_total_credits,
    rh.node_count::FLOAT / npp.total_nodes                       AS runtime_share,
    ROUND(mh.credits_used * (rh.node_count::FLOAT / npp.total_nodes), 9) AS credits
FROM SPCS_RUNTIME_HOURS rh
JOIN nodes_per_pool npp
  ON rh.hour = npp.hour AND rh.pool_name = npp.pool_name
JOIN SNOWFLAKE.ACCOUNT_USAGE.METERING_HISTORY mh
  ON mh.service_type = 'OPENFLOW_COMPUTE_SNOWFLAKE'
  AND mh.name = rh.pool_name
  AND DATE_TRUNC('hour', CONVERT_TIMEZONE('UTC', mh.start_time)) = rh.hour
WHERE rh.pool_name != 'UNKNOWN';


-- ============================================================================
-- STEP 1b-iii: SPCS RUNTIME CPU SHARE (kept for reference/advanced users)
-- ============================================================================
CREATE OR REPLACE VIEW SPCS_RUNTIME_CPU_SHARE
COMMENT = 'Per-runtime hourly CPU usage for advanced CPU-weighted credit splitting'
AS
SELECT
    DATE_TRUNC('hour', timestamp)                                              AS hour,
    resource_attributes:"k8s.namespace.name"::STRING                           AS runtime_namespace,
    REPLACE(resource_attributes:"k8s.namespace.name"::STRING, 'runtime-', '')  AS runtime_key,
    resource_attributes:"openflow.dataplane.id"::STRING                        AS data_plane_id,
    AVG(value::FLOAT)                                                          AS avg_cpu_usage,
    COUNT(DISTINCT resource_attributes:"k8s.pod.name"::STRING)                 AS active_pod_count,
    AVG(value::FLOAT)
        * COUNT(DISTINCT resource_attributes:"k8s.pod.name"::STRING)           AS weighted_cpu
FROM IDENTIFIER($event_table)
WHERE record_type = 'METRIC'
  AND record:"metric":"name"::STRING = 'container.cpu.usage'
  AND resource_attributes:"k8s.namespace.name"::STRING ILIKE 'runtime-%'
  AND resource_attributes:"k8s.container.name"::STRING ILIKE '%-server'
  AND resource_attributes:"cloud.service.provider"::STRING = 'snowflake'
GROUP BY 1, 2, 3, 4;


-- ============================================================================
-- STEP 1c: UNIFIED RUNTIME CREDITS
-- ============================================================================
CREATE OR REPLACE VIEW RUNTIME_CREDITS
COMMENT = 'Unified runtime-level credit attribution for both BYOC and SPCS deployments'
AS
SELECT hour, data_plane_id, data_plane_type, runtime_key, credits
FROM BYOC_RUNTIME_CREDITS

UNION ALL

SELECT hour, data_plane_id, data_plane_type, runtime_key, credits
FROM SPCS_RUNTIME_CREDITS;


-- ============================================================================
-- STEP 2: CONNECTOR RESOURCE USAGE
-- ============================================================================
CREATE OR REPLACE VIEW CONNECTOR_RESOURCE_USAGE
COMMENT = 'Connector-level resource consumption metrics from telemetry events'
AS
SELECT
    DATE_TRUNC('hour', timestamp)                                                  AS hour,
    resource_attributes:"openflow.dataplane.id"::STRING                            AS data_plane_id,
    REPLACE(resource_attributes:"k8s.namespace.name"::STRING, 'runtime-', '')      AS runtime_key,
    record_attributes:"id"::STRING                                                 AS process_group_id,
    record_attributes:"name"::STRING                                               AS process_group_name,
    SUM(CASE WHEN record:"metric":"name"::STRING = 'processgroup.bytes.received'
             THEN value::NUMBER ELSE 0 END)                                        AS bytes_received,
    SUM(CASE WHEN record:"metric":"name"::STRING = 'processgroup.bytes.sent'
             THEN value::NUMBER ELSE 0 END)                                        AS bytes_sent,
    SUM(CASE WHEN record:"metric":"name"::STRING = 'processgroup.bytes.written'
             THEN value::NUMBER ELSE 0 END)                                        AS bytes_written,
    SUM(CASE WHEN record:"metric":"name"::STRING = 'processgroup.bytes.transferred'
             THEN value::NUMBER ELSE 0 END)                                        AS bytes_transferred,
    SUM(CASE WHEN record:"metric":"name"::STRING = 'processgroup.time.processing'
             THEN value::NUMBER ELSE 0 END)                                        AS processing_time_ns,
    SUM(CASE WHEN record:"metric":"name"::STRING = 'processgroup.flowfiles.transferred'
             THEN value::NUMBER ELSE 0 END)                                        AS flowfiles_transferred,
    SUM(CASE WHEN record:"metric":"name"::STRING = 'processgroup.flowfiles.received'
             THEN value::NUMBER ELSE 0 END)                                        AS flowfiles_received,
    SUM(CASE WHEN record:"metric":"name"::STRING = 'processgroup.flowfiles.sent'
             THEN value::NUMBER ELSE 0 END)                                        AS flowfiles_sent,
    AVG(CASE WHEN record:"metric":"name"::STRING = 'processgroup.thread.count.active'
             THEN value::NUMBER END)                                               AS avg_active_threads
FROM IDENTIFIER($event_table)
WHERE record_type = 'METRIC'
  AND record_attributes:"type"::STRING = 'process-group'
  AND record_attributes:"tree.level"::STRING = '1'
  AND resource_attributes:"k8s.namespace.name"::STRING ILIKE 'runtime-%'
GROUP BY 1, 2, 3, 4, 5;


-- ============================================================================
-- STEP 3a: CONNECTOR CREDITS BY DATA VOLUME
-- ============================================================================
CREATE OR REPLACE VIEW CONNECTOR_CREDITS_BY_VOLUME
COMMENT = 'Connector credit attribution proportional to data volume (bytes received + sent)'
AS
WITH connector_shares AS (
    SELECT
        hour, data_plane_id, runtime_key, process_group_id, process_group_name,
        bytes_received, bytes_sent, bytes_written, bytes_transferred,
        processing_time_ns, flowfiles_transferred, avg_active_threads,
        RATIO_TO_REPORT(bytes_received + bytes_sent)
            OVER (PARTITION BY hour, runtime_key)                AS resource_share
    FROM CONNECTOR_RESOURCE_USAGE
    WHERE (bytes_received + bytes_sent) > 0
)
SELECT
    cs.hour,
    DATE_TRUNC('day', cs.hour)              AS day,
    rc.data_plane_type,
    cs.data_plane_id,
    cs.runtime_key,
    cs.process_group_id,
    cs.process_group_name,
    cs.bytes_received,
    cs.bytes_sent,
    cs.bytes_written,
    cs.bytes_transferred,
    cs.processing_time_ns,
    cs.flowfiles_transferred,
    cs.avg_active_threads,
    cs.resource_share,
    rc.credits                              AS runtime_credits,
    ROUND(rc.credits * cs.resource_share, 9) AS attributed_credits
FROM connector_shares cs
JOIN RUNTIME_CREDITS rc
  ON cs.hour = rc.hour
  AND cs.runtime_key = rc.runtime_key;


-- ============================================================================
-- STEP 3b: CONNECTOR CREDITS BY THROUGHPUT
-- ============================================================================
CREATE OR REPLACE VIEW CONNECTOR_CREDITS_BY_THROUGHPUT
COMMENT = 'Connector credit attribution proportional to flowfiles transferred'
AS
WITH connector_shares AS (
    SELECT
        hour, data_plane_id, runtime_key, process_group_id, process_group_name,
        bytes_received, bytes_sent, bytes_written, bytes_transferred,
        processing_time_ns, flowfiles_transferred, avg_active_threads,
        RATIO_TO_REPORT(flowfiles_transferred)
            OVER (PARTITION BY hour, runtime_key)                AS resource_share
    FROM CONNECTOR_RESOURCE_USAGE
    WHERE flowfiles_transferred > 0
)
SELECT
    cs.hour,
    DATE_TRUNC('day', cs.hour)              AS day,
    rc.data_plane_type,
    cs.data_plane_id,
    cs.runtime_key,
    cs.process_group_id,
    cs.process_group_name,
    cs.bytes_received,
    cs.bytes_sent,
    cs.bytes_written,
    cs.bytes_transferred,
    cs.processing_time_ns,
    cs.flowfiles_transferred,
    cs.avg_active_threads,
    cs.resource_share,
    rc.credits                              AS runtime_credits,
    ROUND(rc.credits * cs.resource_share, 9) AS attributed_credits
FROM connector_shares cs
JOIN RUNTIME_CREDITS rc
  ON cs.hour = rc.hour
  AND cs.runtime_key = rc.runtime_key;


-- ============================================================================
-- STEP 3c: CONNECTOR CREDITS WEIGHTED (Composite)
-- ============================================================================
CREATE OR REPLACE VIEW CONNECTOR_CREDITS_WEIGHTED
COMMENT = 'Connector credit attribution using weighted composite (55% bytes, 45% processing time)'
AS
WITH connector_shares AS (
    SELECT
        hour, data_plane_id, runtime_key, process_group_id, process_group_name,
        bytes_received, bytes_sent, bytes_written, bytes_transferred,
        processing_time_ns, flowfiles_transferred, avg_active_threads,
        (0.55 * RATIO_TO_REPORT(bytes_received + bytes_sent)
             OVER (PARTITION BY hour, runtime_key))
      + (0.45 * RATIO_TO_REPORT(processing_time_ns)
             OVER (PARTITION BY hour, runtime_key))
        AS resource_share
    FROM CONNECTOR_RESOURCE_USAGE
    WHERE (bytes_received + bytes_sent + processing_time_ns) > 0
)
SELECT
    cs.hour,
    DATE_TRUNC('day', cs.hour)              AS day,
    rc.data_plane_type,
    cs.data_plane_id,
    cs.runtime_key,
    cs.process_group_id,
    cs.process_group_name,
    cs.bytes_received,
    cs.bytes_sent,
    cs.bytes_written,
    cs.bytes_transferred,
    cs.processing_time_ns,
    cs.flowfiles_transferred,
    cs.avg_active_threads,
    cs.resource_share,
    rc.credits                              AS runtime_credits,
    ROUND(rc.credits * cs.resource_share, 9) AS attributed_credits
FROM connector_shares cs
JOIN RUNTIME_CREDITS rc
  ON cs.hour = rc.hour
  AND cs.runtime_key = rc.runtime_key;


-- ============================================================================
-- STEP 4: VALIDATION & RECONCILIATION
-- ============================================================================

CREATE OR REPLACE VIEW RECONCILIATION_CONNECTOR_VS_RUNTIME
COMMENT = 'Validates that connector attributed credits sum to runtime credits per hour'
AS
SELECT
    rc.hour,
    rc.runtime_key,
    rc.data_plane_type,
    rc.credits                              AS runtime_credits,
    COALESCE(cc.sum_attributed, 0)          AS sum_connector_credits,
    rc.credits - COALESCE(cc.sum_attributed, 0)
                                             AS unattributed_remainder,
    CASE
        WHEN rc.credits = 0 THEN 0
        ELSE ROUND(ABS(rc.credits - COALESCE(cc.sum_attributed, 0)) / rc.credits * 100, 2)
    END                                      AS drift_pct
FROM RUNTIME_CREDITS rc
LEFT JOIN (
    SELECT hour, runtime_key, SUM(attributed_credits) AS sum_attributed
    FROM CONNECTOR_CREDITS_WEIGHTED
    GROUP BY 1, 2
) cc
  ON rc.hour = cc.hour
  AND rc.runtime_key = cc.runtime_key;


CREATE OR REPLACE VIEW RECONCILIATION_POOL_VS_RUNTIME
COMMENT = 'Validates that SPCS runtime attributed credits sum to actual compute pool credits'
AS
SELECT
    src.hour,
    src.pool_name,
    src.pool_total_credits,
    SUM(src.credits)                            AS sum_runtime_credits,
    src.pool_total_credits - SUM(src.credits)   AS unattributed_pool_remainder,
    CASE
        WHEN src.pool_total_credits = 0 THEN 0
        ELSE ROUND(ABS(src.pool_total_credits - SUM(src.credits))
                    / src.pool_total_credits * 100, 2)
    END                                          AS drift_pct
FROM SPCS_RUNTIME_CREDITS src
GROUP BY 1, 2, 3;


-- ============================================================================
-- DEPLOY STREAMLIT APP
-- ============================================================================
-- Upload streamlit_app.py and environment.yml to a stage, then create the app:
--
-- CREATE STAGE IF NOT EXISTS STREAMLIT_STAGE DIRECTORY = (ENABLE = TRUE);
--
-- PUT file:///path/to/streamlit_app.py @STREAMLIT_STAGE/openflow_chargeback/
--     OVERWRITE=TRUE AUTO_COMPRESS=FALSE;
-- PUT file:///path/to/environment.yml @STREAMLIT_STAGE/openflow_chargeback/
--     OVERWRITE=TRUE AUTO_COMPRESS=FALSE;
--
-- CREATE STREAMLIT OPENFLOW_CHARGEBACK
--     ROOT_LOCATION = '@STREAMLIT_STAGE/openflow_chargeback/'
--     MAIN_FILE = 'streamlit_app.py'
--     QUERY_WAREHOUSE = '<YOUR_WAREHOUSE>'
--     TITLE = 'Openflow Credit Chargeback';
-- ============================================================================


-- ============================================================================
-- DONE! Next steps:
-- ============================================================================
-- 1. Run: CALL REFRESH_RUNTIME_POOL_MAPPING();
-- 2. Optionally set team_owner in RUNTIME_POOL_MAPPING for chargeback grouping
-- 3. Deploy the Streamlit app (see instructions above)
-- ============================================================================
SELECT 'Setup complete! Run CALL REFRESH_RUNTIME_POOL_MAPPING(); to populate runtime mapping.' AS status;
