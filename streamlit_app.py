import datetime
import streamlit as st
import pandas as pd
import altair as alt
from snowflake.snowpark.context import get_active_session

session = get_active_session()

SNOWFLAKE_COLORS = ["#29B5E8", "#FF6F61", "#11567F", "#A78BFA", "#34D399", "#F59E0B",
                    "#71D4F5", "#EC4899", "#0D2B45", "#10B981"]

st.markdown("""
<style>
    .block-container { max-width: 95% !important; padding-left: 2rem !important; padding-right: 2rem !important; }
    [data-testid="stDataFrame"] { width: 100% !important; }
    [data-testid="stDataFrame"] > div { width: 100% !important; }
</style>
""", unsafe_allow_html=True)

SLOTS_PER_NODE = {"SMALL": 2, "MEDIUM": 3, "LARGE": 3}
CORES_TO_SIZE = {1: "SMALL", 4: "MEDIUM", 8: "LARGE"}
CORES_TO_POOL = {
    1: "INTERNAL_OPENFLOW_0_SMALL",
    4: "INTERNAL_OPENFLOW_0_MEDIUM",
    8: "INTERNAL_OPENFLOW_0_LARGE",
}


def _df_height(df, row_height=35, header=35, max_height=600, min_height=100):
    return min(max_height, max(min_height, header + len(df) * row_height))


def _fmt_day(df, col="DAY"):
    df = df.copy()
    df[col] = pd.to_datetime(df[col]).dt.strftime("%b %d")
    return df


def run_query(sql: str, suppress_errors=False) -> pd.DataFrame:
    try:
        return session.sql(sql).to_pandas()
    except Exception as e:
        if not suppress_errors:
            st.warning(f"Query issue: {str(e)[:200]}")
        return pd.DataFrame()


@st.cache_data(ttl=3600, show_spinner=False)
def discover_event_tables():
    tables = []
    try:
        rows = session.sql("SHOW OPENFLOW DATA PLANE INTEGRATIONS").collect()
        for row in rows:
            int_name = row["name"]
            props_rows = session.sql(f"DESCRIBE INTEGRATION {int_name}").collect()
            props = {r["property"]: r["property_value"] for r in props_rows}
            et = props.get("EVENT_TABLE", "").strip()
            if et:
                tables.append(et)
        if not tables:
            param_rows = session.sql("SHOW PARAMETERS LIKE 'EVENT_TABLE' IN ACCOUNT").collect()
            if param_rows:
                tables.append(param_rows[0]["value"])
    except Exception:
        pass
    if not tables:
        tables.append("SNOWFLAKE.TELEMETRY.EVENTS")
    return list(dict.fromkeys(tables))


st.sidebar.title("☁️ Openflow Chargeback")

@st.cache_data(ttl=3600, show_spinner=False)
def list_warehouses():
    try:
        rows = session.sql("SHOW WAREHOUSES").collect()
        return sorted([r["name"] for r in rows])
    except Exception:
        return []

warehouses = list_warehouses()
current_wh = session.sql("SELECT CURRENT_WAREHOUSE()").collect()[0][0]
default_idx = warehouses.index(current_wh) if current_wh in warehouses else 0
selected_wh = st.sidebar.selectbox("Warehouse", warehouses, index=default_idx)
if selected_wh and selected_wh != current_wh:
    session.sql(f"USE WAREHOUSE {selected_wh}").collect()

event_tables = discover_event_tables()
EVENT_TABLE = st.sidebar.selectbox("Event Table", event_tables)

page = st.sidebar.radio(
    "Navigate",
    ["📊 Overview", "🖥️ Runtime Attribution", "🔗 Connector Attribution", "⚖️ Reconciliation"],
)

default_end = datetime.date.today()
default_start = default_end - datetime.timedelta(days=7)
date_range = st.sidebar.date_input(
    "Date range",
    value=(default_start, default_end),
    max_value=default_end,
)
if isinstance(date_range, tuple) and len(date_range) == 2:
    start_date, end_date = date_range
else:
    start_date, end_date = default_start, default_end

start_str = start_date.strftime("%Y-%m-%d")
end_str = end_date.strftime("%Y-%m-%d")

st.sidebar.divider()
ctx_role = session.sql("SELECT CURRENT_ROLE()").collect()[0][0]
st.sidebar.caption(f"Role: {ctx_role}  |  WH: {selected_wh}")


def build_byoc_sql(start, end):
    return f"""
SELECT
    DATE_TRUNC('hour', CONVERT_TIMEZONE('UTC', start_time))  AS hour,
    DATE_TRUNC('day', CONVERT_TIMEZONE('UTC', start_time))   AS day,
    data_plane_id,
    'BYOC'                          AS data_plane_type,
    runtime_key,
    runtime_credits_used            AS credits
FROM SNOWFLAKE.ACCOUNT_USAGE.OPENFLOW_USAGE_HISTORY
WHERE data_plane_type = 'BYOC'
  AND start_time >= '{start}'
  AND start_time < DATEADD(day, 1, '{end}'::DATE)
"""


def build_spcs_metering_sql(start, end):
    return f"""
SELECT
    DATE_TRUNC('hour', CONVERT_TIMEZONE('UTC', start_time)) AS hour,
    DATE_TRUNC('day', CONVERT_TIMEZONE('UTC', start_time))  AS day,
    name                           AS pool_name,
    'SNOWFLAKE'                    AS data_plane_type,
    credits_used                   AS credits
FROM SNOWFLAKE.ACCOUNT_USAGE.METERING_HISTORY
WHERE service_type = 'OPENFLOW_COMPUTE_SNOWFLAKE'
  AND start_time >= '{start}'
  AND start_time < DATEADD(day, 1, '{end}'::DATE)
"""


def build_spcs_cpu_sql(event_table, start, end):
    return f"""
SELECT
    DATE_TRUNC('hour', timestamp) AS hour,
    REPLACE(resource_attributes:"k8s.namespace.name"::STRING, 'runtime-', '') AS runtime_key,
    resource_attributes:"openflow.dataplane.id"::STRING AS data_plane_id,
    AVG(value::FLOAT) AS avg_cpu_usage,
    COUNT(DISTINCT resource_attributes:"k8s.pod.name"::STRING) AS active_pod_count,
    AVG(value::FLOAT) * COUNT(DISTINCT resource_attributes:"k8s.pod.name"::STRING) AS weighted_cpu
FROM {event_table}
WHERE record_type = 'METRIC'
  AND record:"metric":"name"::STRING = 'container.cpu.usage'
  AND resource_attributes:"k8s.namespace.name"::STRING ILIKE 'runtime-%'
  AND resource_attributes:"k8s.container.name"::STRING ILIKE '%%-server'
  AND resource_attributes:"cloud.service.provider"::STRING = 'snowflake'
  AND timestamp >= '{start}'
  AND timestamp < DATEADD(day, 1, '{end}'::DATE)
GROUP BY 1, 2, 3
"""


def build_connector_sql(event_table, start, end):
    return f"""
SELECT
    DATE_TRUNC('hour', timestamp) AS hour,
    DATE_TRUNC('day', timestamp) AS day,
    resource_attributes:"openflow.dataplane.id"::STRING AS data_plane_id,
    REPLACE(resource_attributes:"k8s.namespace.name"::STRING, 'runtime-', '') AS runtime_key,
    record_attributes:"id"::STRING AS process_group_id,
    record_attributes:"name"::STRING AS process_group_name,
    SUM(CASE WHEN record:"metric":"name"::STRING = 'processgroup.bytes.received'
             THEN value::NUMBER ELSE 0 END) AS bytes_received,
    SUM(CASE WHEN record:"metric":"name"::STRING = 'processgroup.bytes.sent'
             THEN value::NUMBER ELSE 0 END) AS bytes_sent,
    SUM(CASE WHEN record:"metric":"name"::STRING = 'processgroup.time.processing'
             THEN value::NUMBER ELSE 0 END) AS processing_time_ns
FROM {event_table}
WHERE record_type = 'METRIC'
  AND record_attributes:"type"::STRING = 'process-group'
  AND record_attributes:"tree.level"::STRING = '1'
  AND resource_attributes:"k8s.namespace.name"::STRING ILIKE 'runtime-%'
  AND timestamp >= '{start}'
  AND timestamp < DATEADD(day, 1, '{end}'::DATE)
GROUP BY 1, 2, 3, 4, 5, 6
"""


def build_discovery_sql(event_table, start, end):
    return f"""
SELECT
    REPLACE(resource_attributes:"k8s.namespace.name"::STRING, 'runtime-', '') AS runtime_key,
    resource_attributes:"openflow.dataplane.id"::STRING AS data_plane_id,
    MAX(value::NUMBER) AS max_cores,
    CASE MAX(value::NUMBER)
        WHEN 1 THEN 'SMALL' WHEN 4 THEN 'MEDIUM' WHEN 8 THEN 'LARGE' ELSE 'UNKNOWN' END AS runtime_size,
    CASE MAX(value::NUMBER)
        WHEN 1 THEN 'INTERNAL_OPENFLOW_0_SMALL'
        WHEN 4 THEN 'INTERNAL_OPENFLOW_0_MEDIUM'
        WHEN 8 THEN 'INTERNAL_OPENFLOW_0_LARGE'
        ELSE 'UNKNOWN' END AS inferred_pool_name,
    MAX(timestamp) AS last_seen
FROM {event_table}
WHERE record_type = 'METRIC'
  AND record:"metric":"name"::STRING = 'cores.available'
  AND resource_attributes:"k8s.namespace.name"::STRING ILIKE 'runtime-%'
  AND resource_attributes:"cloud.service.provider"::STRING = 'snowflake'
  AND timestamp >= '{start}'
  AND timestamp < DATEADD(day, 1, '{end}'::DATE)
GROUP BY 1, 2
"""


def build_spcs_runtime_hours_sql(event_table, start, end):
    return f"""
SELECT
    DATE_TRUNC('hour', timestamp) AS hour,
    REPLACE(resource_attributes:"k8s.namespace.name"::STRING, 'runtime-', '') AS runtime_key,
    resource_attributes:"openflow.dataplane.id"::STRING AS data_plane_id,
    MAX(value::NUMBER) AS cores,
    COUNT(DISTINCT resource_attributes:"k8s.pod.name"::STRING) AS node_count
FROM {event_table}
WHERE record_type = 'METRIC'
  AND record:"metric":"name"::STRING = 'cores.available'
  AND resource_attributes:"k8s.namespace.name"::STRING ILIKE 'runtime-%'
  AND resource_attributes:"cloud.service.provider"::STRING = 'snowflake'
  AND timestamp >= '{start}'
  AND timestamp < DATEADD(day, 1, '{end}'::DATE)
GROUP BY 1, 2, 3
"""


def compute_runtime_credits(byoc_df, spcs_metering_df, spcs_cpu_df, mapping_df, runtime_hours_df=None):
    runtime_rows = []
    spcs_detail = pd.DataFrame()

    if not byoc_df.empty:
        byoc_daily = (
            byoc_df.groupby(["DAY", "DATA_PLANE_TYPE", "RUNTIME_KEY"])
            .agg(CREDITS=("CREDITS", "sum"))
            .reset_index()
        )
        runtime_rows.append(byoc_daily)

    if runtime_hours_df is not None and not runtime_hours_df.empty and not spcs_metering_df.empty:
        rh = runtime_hours_df.copy()
        rh["HOUR"] = pd.to_datetime(rh["HOUR"], utc=True).dt.tz_localize(None)
        rh["RUNTIME_SIZE"] = rh["CORES"].map(CORES_TO_SIZE)
        rh["POOL_NAME"] = rh["CORES"].map(CORES_TO_POOL)
        rh = rh.dropna(subset=["POOL_NAME"])

        if "NODE_COUNT" not in rh.columns:
            rh["NODE_COUNT"] = 1
        nodes_per_pool_hour = (
            rh.groupby(["HOUR", "POOL_NAME", "RUNTIME_SIZE"])["NODE_COUNT"]
            .sum().reset_index()
            .rename(columns={"NODE_COUNT": "POOL_TOTAL_NODES"})
        )
        rh = rh.merge(nodes_per_pool_hour, on=["HOUR", "POOL_NAME", "RUNTIME_SIZE"])
        rh["RUNTIME_SHARE"] = rh["NODE_COUNT"] / rh["POOL_TOTAL_NODES"]

        sm = spcs_metering_df.copy()
        sm["HOUR"] = pd.to_datetime(sm["HOUR"], utc=True).dt.tz_localize(None)
        sm_hourly = sm.groupby(["HOUR", "POOL_NAME"]).agg(POOL_CREDITS=("CREDITS", "sum")).reset_index()

        rh = rh.merge(sm_hourly, on=["HOUR", "POOL_NAME"], how="inner")
        rh["CREDITS"] = rh["POOL_CREDITS"] * rh["RUNTIME_SHARE"]
        rh["DAY"] = rh["HOUR"].dt.normalize()
        rh["DATA_PLANE_TYPE"] = "SNOWFLAKE"

        spcs_detail = rh.copy()

        spcs_daily = (
            rh.groupby(["DAY", "DATA_PLANE_TYPE", "RUNTIME_KEY"])
            .agg(CREDITS=("CREDITS", "sum"))
            .reset_index()
        )
        runtime_rows.append(spcs_daily)

    elif not spcs_cpu_df.empty and not spcs_metering_df.empty and not mapping_df.empty:
        cpu_mapped = spcs_cpu_df.merge(
            mapping_df[["RUNTIME_KEY", "POOL_NAME"]], on="RUNTIME_KEY", how="inner"
        )
        if not cpu_mapped.empty:
            pool_totals = cpu_mapped.groupby(["HOUR", "POOL_NAME"])["WEIGHTED_CPU"].sum().reset_index()
            pool_totals.rename(columns={"WEIGHTED_CPU": "POOL_TOTAL_CPU"}, inplace=True)
            cpu_mapped = cpu_mapped.merge(pool_totals, on=["HOUR", "POOL_NAME"])
            cpu_mapped["RUNTIME_SHARE"] = cpu_mapped["WEIGHTED_CPU"] / cpu_mapped["POOL_TOTAL_CPU"]
            spcs_hourly = spcs_metering_df.rename(columns={"POOL_NAME": "POOL_NAME_M"})
            cpu_mapped = cpu_mapped.merge(
                spcs_hourly[["HOUR", "POOL_NAME_M", "CREDITS"]].rename(
                    columns={"POOL_NAME_M": "POOL_NAME", "CREDITS": "POOL_CREDITS"}
                ),
                on=["HOUR", "POOL_NAME"],
                how="inner",
            )
            cpu_mapped["CREDITS"] = cpu_mapped["POOL_CREDITS"] * cpu_mapped["RUNTIME_SHARE"]
            cpu_mapped["DAY"] = cpu_mapped["HOUR"].dt.floor("D")
            cpu_mapped["DATA_PLANE_TYPE"] = "SNOWFLAKE"
            spcs_daily = (
                cpu_mapped.groupby(["DAY", "DATA_PLANE_TYPE", "RUNTIME_KEY"])
                .agg(CREDITS=("CREDITS", "sum"))
                .reset_index()
            )
            runtime_rows.append(spcs_daily)

    daily = pd.DataFrame(columns=["DAY", "DATA_PLANE_TYPE", "RUNTIME_KEY", "CREDITS"])
    if runtime_rows:
        daily = pd.concat(runtime_rows, ignore_index=True)
    return daily, spcs_detail


def compute_connector_credits(connector_df, runtime_credits_hourly, model="weighted"):
    if connector_df.empty or runtime_credits_hourly.empty:
        return pd.DataFrame()

    df = connector_df.copy()
    df["BYTES_TOTAL"] = df["BYTES_RECEIVED"] + df["BYTES_SENT"]

    if model == "volume":
        metric_col = "BYTES_TOTAL"
    else:
        df["BYTES_SHARE"] = df.groupby(["HOUR", "RUNTIME_KEY"])["BYTES_TOTAL"].transform(
            lambda x: x / x.sum() if x.sum() > 0 else 0
        )
        df["PROCESSING_SHARE"] = df.groupby(["HOUR", "RUNTIME_KEY"])["PROCESSING_TIME_NS"].transform(
            lambda x: x / x.sum() if x.sum() > 0 else 0
        )
        df["WEIGHTED_SCORE"] = 0.55 * df["BYTES_SHARE"] + 0.45 * df["PROCESSING_SHARE"]
        metric_col = "WEIGHTED_SCORE"

    if metric_col != "WEIGHTED_SCORE":
        df["SHARE"] = df.groupby(["HOUR", "RUNTIME_KEY"])[metric_col].transform(
            lambda x: x / x.sum() if x.sum() > 0 else 0
        )
    else:
        df["SHARE"] = df["WEIGHTED_SCORE"]

    df["HOUR"] = pd.to_datetime(df["HOUR"], utc=True).dt.tz_localize(None)
    rcr = runtime_credits_hourly[["HOUR", "RUNTIME_KEY", "CREDITS"]].rename(
        columns={"CREDITS": "RUNTIME_CREDITS"}
    ).copy()
    rcr["HOUR"] = pd.to_datetime(rcr["HOUR"], utc=True).dt.tz_localize(None)
    merged = df.merge(rcr, on=["HOUR", "RUNTIME_KEY"], how="inner")
    merged["ATTRIBUTED_CREDITS"] = merged["RUNTIME_CREDITS"] * merged["SHARE"]
    if "BYTES_SHARE" in merged.columns:
        merged["CREDITS_FROM_BYTES"] = merged["RUNTIME_CREDITS"] * 0.55 * merged["BYTES_SHARE"]
        merged["CREDITS_FROM_PROCESSING"] = merged["RUNTIME_CREDITS"] * 0.45 * merged["PROCESSING_SHARE"]
    return merged


@st.cache_data(ttl=3600, show_spinner="Loading metering data...")
def load_metering_data(start, end):
    byoc = run_query(build_byoc_sql(start, end), suppress_errors=True)
    spcs = run_query(build_spcs_metering_sql(start, end), suppress_errors=True)
    return byoc, spcs


@st.cache_data(ttl=3600, show_spinner="Loading telemetry data...")
def load_telemetry_data(start, end, event_table=""):
    spcs_cpu = run_query(build_spcs_cpu_sql(event_table, start, end), suppress_errors=True)
    connectors = run_query(build_connector_sql(event_table, start, end), suppress_errors=True)
    discovery = run_query(build_discovery_sql(event_table, start, end), suppress_errors=True)
    runtime_hours = run_query(build_spcs_runtime_hours_sql(event_table, start, end), suppress_errors=True)
    return spcs_cpu, connectors, discovery, runtime_hours


byoc_df, spcs_metering_df = load_metering_data(start_str, end_str)
spcs_cpu_df, connector_df, discovery_df, runtime_hours_df = load_telemetry_data(start_str, end_str, EVENT_TABLE)

for df in [byoc_df, spcs_metering_df, spcs_cpu_df, connector_df, runtime_hours_df]:
    if not df.empty:
        for col in ["DAY", "HOUR"]:
            if col in df.columns:
                df[col] = pd.to_datetime(df[col], utc=True).dt.tz_localize(None)
        if "DAY" in df.columns:
            df["DAY"] = df["DAY"].dt.normalize()

mapping_df = pd.DataFrame()

event_table_available = not spcs_cpu_df.empty or not connector_df.empty or not discovery_df.empty

if event_table_available and not discovery_df.empty:
    mapping_df = discovery_df[["RUNTIME_KEY", "INFERRED_POOL_NAME", "RUNTIME_SIZE"]].rename(
        columns={"INFERRED_POOL_NAME": "POOL_NAME"}
    )

runtime_daily, spcs_detail = compute_runtime_credits(
    byoc_df, spcs_metering_df, spcs_cpu_df, mapping_df, runtime_hours_df
)

runtime_hourly = pd.DataFrame()
hourly_parts = []
if not byoc_df.empty:
    hourly_parts.append(byoc_df[["HOUR", "RUNTIME_KEY", "CREDITS"]].copy())
if not spcs_detail.empty:
    spcs_hourly_credits = (
        spcs_detail.groupby(["HOUR", "RUNTIME_KEY"])
        .agg(CREDITS=("CREDITS", "sum")).reset_index()
    )
    hourly_parts.append(spcs_hourly_credits)
if hourly_parts:
    runtime_hourly = pd.concat(hourly_parts, ignore_index=True)

has_metering = not byoc_df.empty or not spcs_metering_df.empty


if page == "📊 Overview":
    st.title("📊 Openflow Credit Attribution")

    if not has_metering:
        st.info(
            "No Openflow consumption data found for the selected date range. "
            "Ensure you have access to SNOWFLAKE.ACCOUNT_USAGE views and "
            "that Openflow runtimes were active during this period."
        )
        st.stop()

    byoc_total = byoc_df["CREDITS"].sum() if not byoc_df.empty else 0
    spcs_total = spcs_metering_df["CREDITS"].sum() if not spcs_metering_df.empty else 0
    spcs_no_control = 0
    control_total = 0
    if not spcs_metering_df.empty:
        is_control = spcs_metering_df["POOL_NAME"].str.contains("CONTROL", case=False, na=False)
        control_total = spcs_metering_df.loc[is_control, "CREDITS"].sum()
        spcs_no_control = spcs_total - control_total
    total_credits = byoc_total + spcs_total

    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Total Openflow Credits", f"{total_credits:,.2f}")
    c2.metric("BYOC Credits", f"{byoc_total:,.2f}")
    c3.metric("SPCS Compute Credits", f"{spcs_no_control:,.2f}")
    c4.metric("SPCS Control Pool", f"{control_total:,.2f}")

    if not event_table_available:
        st.info(
            f"Event table (`{EVENT_TABLE}`) is not accessible with your current role. "
            "Pool-level totals from METERING_HISTORY are shown below. "
            "For runtime and connector-level attribution, grant SELECT on your event table."
        )

    st.subheader("Daily Credit Trend")
    daily_trend = pd.DataFrame()
    if not byoc_df.empty:
        bd = byoc_df.groupby("DAY").agg(CREDITS=("CREDITS", "sum")).reset_index()
        bd["TYPE"] = "BYOC"
        daily_trend = pd.concat([daily_trend, bd])
    if not spcs_metering_df.empty:
        sd = spcs_metering_df.groupby("DAY").agg(CREDITS=("CREDITS", "sum")).reset_index()
        sd["TYPE"] = "SPCS"
        daily_trend = pd.concat([daily_trend, sd])

    if not daily_trend.empty:
        chart = (
            alt.Chart(_fmt_day(daily_trend))
            .mark_bar(opacity=0.7)
            .encode(
                x=alt.X("DAY:O", title="Date", sort=None),
                y=alt.Y("CREDITS:Q", title="Credits", stack=True),
                color=alt.Color("TYPE:N", title="Deployment Type", scale=alt.Scale(range=SNOWFLAKE_COLORS)),
                tooltip=["DAY:O", "TYPE:N", alt.Tooltip("CREDITS:Q", format=",.2f")],
            )
            .properties(height=350)
        )
        st.altair_chart(chart, use_container_width=True)

    col1, col2 = st.columns(2)
    with col1:
        st.subheader("Credits by Pool")
        if not spcs_metering_df.empty:
            pool_summary = (
                spcs_metering_df.groupby("POOL_NAME")
                .agg(CREDITS=("CREDITS", "sum"))
                .reset_index()
                .sort_values("CREDITS", ascending=False)
            )
            pie = (
                alt.Chart(pool_summary)
                .mark_arc(innerRadius=50)
                .encode(
                    theta=alt.Theta("CREDITS:Q"),
                    color=alt.Color("POOL_NAME:N", title="Pool", scale=alt.Scale(range=SNOWFLAKE_COLORS)),
                    tooltip=["POOL_NAME:N", alt.Tooltip("CREDITS:Q", format=",.2f")],
                )
                .properties(height=300)
            )
            st.altair_chart(pie, use_container_width=True)
        elif not byoc_df.empty:
            type_data = pd.DataFrame({"Type": ["BYOC"], "Credits": [byoc_total]})
            pie = (
                alt.Chart(type_data)
                .mark_arc(innerRadius=50)
                .encode(
                    theta=alt.Theta("Credits:Q"),
                    color=alt.Color("Type:N", scale=alt.Scale(range=SNOWFLAKE_COLORS)),
                    tooltip=["Type:N", alt.Tooltip("Credits:Q", format=",.2f")],
                )
                .properties(height=300)
            )
            st.altair_chart(pie, use_container_width=True)

    with col2:
        st.subheader("Top Runtimes by Credits")
        if not runtime_daily.empty:
            top_rt = (
                runtime_daily.groupby("RUNTIME_KEY")
                .agg(CREDITS=("CREDITS", "sum"))
                .reset_index()
                .sort_values("CREDITS", ascending=False)
                .head(10)
            )
            bar = (
                alt.Chart(top_rt)
                .mark_bar()
                .encode(
                    x=alt.X("CREDITS:Q", title="Credits"),
                    y=alt.Y("RUNTIME_KEY:N", sort="-x", title="Runtime"),
                    color=alt.Color("RUNTIME_KEY:N", legend=None, scale=alt.Scale(range=SNOWFLAKE_COLORS)),
                    tooltip=["RUNTIME_KEY:N", alt.Tooltip("CREDITS:Q", format=",.4f")],
                )
                .properties(height=300)
            )
            st.altair_chart(bar, use_container_width=True)
        else:
            st.info("Runtime-level attribution requires event table access for SPCS deployments.")

    st.subheader("SPCS Pool Daily Breakdown")
    if not spcs_metering_df.empty:
        pool_daily = (
            spcs_metering_df.groupby(["DAY", "POOL_NAME"])
            .agg(CREDITS=("CREDITS", "sum"))
            .reset_index()
        )
        pool_chart = (
            alt.Chart(_fmt_day(pool_daily))
            .mark_bar()
            .encode(
                x=alt.X("DAY:O", title="Date", sort=None),
                y=alt.Y("CREDITS:Q", title="Credits", stack=True),
                color=alt.Color("POOL_NAME:N", title="Pool", scale=alt.Scale(range=SNOWFLAKE_COLORS)),
                tooltip=["DAY:O", "POOL_NAME:N", alt.Tooltip("CREDITS:Q", format=",.4f")],
            )
            .properties(height=300)
        )
        st.altair_chart(pool_chart, use_container_width=True)


elif page == "🖥️ Runtime Attribution":
    st.title("🖥️ Runtime-level credit attribution")

    if not event_table_available:
        st.warning(
            f"Event table (`{EVENT_TABLE}`) is not accessible. "
            "Runtime-level attribution for SPCS requires `container.cpu.usage` metrics from the event table. "
            "BYOC runtime credits (if any) are shown directly from OPENFLOW_USAGE_HISTORY."
        )

    if runtime_daily.empty and byoc_df.empty:
        st.info("No runtime credit data for the selected date range.")
        if not spcs_metering_df.empty:
            st.subheader("Pool-Level Credits (unapportioned)")
            st.caption("These are total pool credits. To split by runtime, grant event table access.")
            pool_table = (
                spcs_metering_df.groupby("POOL_NAME")
                .agg(TOTAL_CREDITS=("CREDITS", "sum"), DAYS=("DAY", "nunique"))
                .reset_index()
                .sort_values("TOTAL_CREDITS", ascending=False)
            )
            st.dataframe(pool_table, use_container_width=True, height=_df_height(pool_table))
        st.stop()

    type_filter = st.selectbox("Filter by deployment type", ["All", "BYOC", "SNOWFLAKE"])
    filtered = runtime_daily.copy()
    if type_filter != "All":
        filtered = filtered[filtered["DATA_PLANE_TYPE"] == type_filter]

    all_runtimes = sorted(filtered["RUNTIME_KEY"].unique().tolist()) if not filtered.empty else []
    selected_runtimes = st.multiselect("Filter by runtime", all_runtimes, default=all_runtimes)
    if selected_runtimes:
        filtered = filtered[filtered["RUNTIME_KEY"].isin(selected_runtimes)]
    else:
        filtered = filtered.head(0)

    st.subheader("Runtime Credits Over Time")
    filtered_chart = _fmt_day(filtered) if not filtered.empty else filtered
    mark = alt.Chart(filtered_chart).mark_bar(opacity=0.7)
    area = (
        mark
        .encode(
            x=alt.X("DAY:O", title="Date", sort=None),
            y=alt.Y("CREDITS:Q", title="Credits", stack=True),
            color=alt.Color("RUNTIME_KEY:N", title="Runtime", scale=alt.Scale(range=SNOWFLAKE_COLORS)),
            tooltip=["DAY:O", "RUNTIME_KEY:N", alt.Tooltip("CREDITS:Q", format=",.4f")],
        )
        .properties(height=400)
    )
    st.altair_chart(area, use_container_width=True)

    if not spcs_detail.empty:
        spcs_hourly_filtered = spcs_detail[spcs_detail["RUNTIME_KEY"].isin(selected_runtimes)] if selected_runtimes else spcs_detail.head(0)
        if not spcs_hourly_filtered.empty:
            st.subheader("Hourly Nodes & Credits (SPCS)")
            all_hours = pd.date_range(
                start=pd.Timestamp(start_date),
                end=pd.Timestamp(end_date) + pd.Timedelta(hours=23),
                freq="h",
            )
            runtimes = spcs_hourly_filtered["RUNTIME_KEY"].unique()
            spine = pd.MultiIndex.from_product([all_hours, runtimes], names=["HOUR", "RUNTIME_KEY"]).to_frame(index=False)
            hourly_rt = (
                spcs_hourly_filtered.groupby(["HOUR", "RUNTIME_KEY"])
                .agg(NODES=("NODE_COUNT", "sum"), CREDITS=("CREDITS", "sum"))
                .reset_index()
            )
            hourly_rt = spine.merge(hourly_rt, on=["HOUR", "RUNTIME_KEY"], how="left").fillna(0)
            hourly_rt["HOUR_LABEL"] = hourly_rt["HOUR"].dt.strftime("%b %d %H:%M")
            n_hours = hourly_rt["HOUR"].nunique()
            chart_width = max(600, n_hours * 16)
            node_chart = (
                alt.Chart(hourly_rt)
                .mark_bar()
                .encode(
                    x=alt.X("HOUR_LABEL:O", title="Hour", sort=None, axis=alt.Axis(labelAngle=-45, labelOverlap=False)),
                    y=alt.Y("NODES:Q", title="Nodes", stack=True),
                    color=alt.Color("RUNTIME_KEY:N", title="Runtime", scale=alt.Scale(range=SNOWFLAKE_COLORS)),
                    tooltip=["HOUR_LABEL:O", "RUNTIME_KEY:N", alt.Tooltip("NODES:Q", format=","), alt.Tooltip("CREDITS:Q", format=",.4f")],
                )
                .properties(height=350, width=chart_width)
            )
            st.altair_chart(node_chart, use_container_width=(n_hours <= 72))

    st.subheader("Runtime Summary")
    summary = (
        filtered.groupby(["RUNTIME_KEY", "DATA_PLANE_TYPE"])
        .agg(
            TOTAL_CREDITS=("CREDITS", "sum"),
            AVG_DAILY_CREDITS=("CREDITS", "mean"),
            DAYS_ACTIVE=("DAY", "nunique"),
        )
        .reset_index()
        .sort_values("TOTAL_CREDITS", ascending=False)
    )
    last_seen_parts = []
    if not runtime_hourly.empty:
        hourly_last = runtime_hourly.groupby("RUNTIME_KEY")["HOUR"].max().reset_index().rename(columns={"HOUR": "LAST_SEEN"})
        last_seen_parts.append(hourly_last)
    if not discovery_df.empty and "LAST_SEEN" in discovery_df.columns:
        disc_last = discovery_df.groupby("RUNTIME_KEY")["LAST_SEEN"].max().reset_index()
        last_seen_parts.append(disc_last)
    if last_seen_parts:
        all_last = pd.concat(last_seen_parts, ignore_index=True).groupby("RUNTIME_KEY")["LAST_SEEN"].max().reset_index()
        summary = summary.merge(all_last, on="RUNTIME_KEY", how="left")
    st.dataframe(summary, use_container_width=True, height=_df_height(summary))

    st.subheader("Runtime Size Discovery (SPCS)")
    if not discovery_df.empty:
        st.dataframe(discovery_df, use_container_width=True, height=_df_height(discovery_df))
    else:
        st.info("No runtime discovery data. Event table access is required for auto-discovery.")

    if not spcs_detail.empty:
        st.subheader("SPCS Node-Weighted Attribution Detail")
        st.caption("Credits split proportionally by node count per pool per hour. Multi-node runtimes get proportionally more credits.")
        spcs_filtered = spcs_detail[spcs_detail["RUNTIME_KEY"].isin(selected_runtimes)] if selected_runtimes else spcs_detail.head(0)
        spcs_summary = (
            spcs_filtered.groupby(["RUNTIME_KEY", "POOL_NAME", "RUNTIME_SIZE"])
            .agg(
                TOTAL_CREDITS=("CREDITS", "sum"),
                HOURS_ACTIVE=("HOUR", "nunique"),
                AVG_NODE_COUNT=("NODE_COUNT", "mean"),
                AVG_POOL_TOTAL_NODES=("POOL_TOTAL_NODES", "mean"),
                AVG_SHARE=("RUNTIME_SHARE", "mean"),
            ).reset_index().sort_values("TOTAL_CREDITS", ascending=False)
        )
        spcs_summary["SLOTS_PER_NODE"] = spcs_summary["RUNTIME_SIZE"].map(SLOTS_PER_NODE)
        st.dataframe(spcs_summary, use_container_width=True, height=_df_height(spcs_summary))


elif page == "🔗 Connector Attribution":
    st.title("🔗 Connector-level credit attribution")

    model = st.radio(
        "Attribution model",
        ["Weighted Composite", "Data Volume"],
        index=0,
        horizontal=True,
        help=(
            "**Weighted Composite**: 55% bytes + 45% processing time. "
            "**Data Volume**: Proportional to bytes received + sent."
        ),
    )
    model_key = {"Weighted Composite": "weighted", "Data Volume": "volume"}.get(model, "weighted")

    if connector_df.empty:
        st.warning(
            f"No connector telemetry data found. This requires access to the event table (`{EVENT_TABLE}`) "
            "and active connectors during the selected period."
        )
        st.stop()

    if runtime_hourly.empty:
        st.info("No runtime credit data available to attribute to connectors.")
        st.stop()

    attributed = compute_connector_credits(connector_df, runtime_hourly, model=model_key)
    if attributed.empty:
        st.warning("Could not compute connector attribution. Check runtime-to-connector join.")
        st.stop()

    runtimes = ["All"] + sorted(attributed["RUNTIME_KEY"].unique().tolist())
    selected_runtime = st.selectbox("Filter by runtime", runtimes)
    if selected_runtime != "All":
        attributed = attributed[attributed["RUNTIME_KEY"] == selected_runtime]

    st.subheader(f"Connector Credits Over Time ({model})")
    daily_conn = (
        attributed.assign(DAY=attributed["HOUR"].dt.floor("D"))
        .groupby(["DAY", "PROCESS_GROUP_NAME"])
        .agg(ATTRIBUTED_CREDITS=("ATTRIBUTED_CREDITS", "sum"))
        .reset_index()
    )
    if not daily_conn.empty:
        area = (
            alt.Chart(_fmt_day(daily_conn))
            .mark_bar(opacity=0.7)
            .encode(
                x=alt.X("DAY:O", title="Date", sort=None),
                y=alt.Y("ATTRIBUTED_CREDITS:Q", title="Attributed Credits", stack=True),
                color=alt.Color("PROCESS_GROUP_NAME:N", title="Connector", scale=alt.Scale(range=SNOWFLAKE_COLORS)),
                tooltip=[
                    "DAY:O",
                    "PROCESS_GROUP_NAME:N",
                    alt.Tooltip("ATTRIBUTED_CREDITS:Q", format=",.6f"),
                ],
            )
            .properties(height=400)
        )
        st.altair_chart(area, use_container_width=True)

    st.subheader("Connector Summary")
    agg_dict = {
        "CONNECTOR_TOTAL_CREDITS": ("ATTRIBUTED_CREDITS", "sum"),
        "TOTAL_BYTES_RECEIVED": ("BYTES_RECEIVED", "sum"),
        "TOTAL_BYTES_SENT": ("BYTES_SENT", "sum"),
        "TOTAL_PROCESSING_TIME_MS": ("PROCESSING_TIME_NS", lambda x: x.sum() / 1e6),
    }
    if "CREDITS_FROM_BYTES" in attributed.columns:
        agg_dict["CREDITS_FROM_BYTES"] = ("CREDITS_FROM_BYTES", "sum")
        agg_dict["CREDITS_FROM_PROCESSING"] = ("CREDITS_FROM_PROCESSING", "sum")
    conn_summary = (
        attributed.groupby(["RUNTIME_KEY", "PROCESS_GROUP_NAME"])
        .agg(**agg_dict)
        .reset_index()
        .sort_values("CONNECTOR_TOTAL_CREDITS", ascending=False)
    )
    runtime_totals = conn_summary.groupby("RUNTIME_KEY")["CONNECTOR_TOTAL_CREDITS"].transform("sum")
    conn_summary.insert(2, "RUNTIME_TOTAL_CREDITS", runtime_totals)
    conn_summary.insert(3, "PCT_OF_RUNTIME", (conn_summary["CONNECTOR_TOTAL_CREDITS"] / runtime_totals * 100).round(2).astype(str) + "%")
    st.dataframe(conn_summary, use_container_width=True, height=_df_height(conn_summary))

    st.subheader("Attribution Model Comparison")
    st.caption("Compare how different models attribute credits for the same connectors")
    vol_df = compute_connector_credits(connector_df, runtime_hourly, model="volume")
    wgt_df = compute_connector_credits(connector_df, runtime_hourly, model="weighted")

    comparison_rows = []
    for label, cdf in [("Volume", vol_df), ("Weighted", wgt_df)]:
        if not cdf.empty:
            agg = (
                cdf.groupby("PROCESS_GROUP_NAME")
                .agg(CREDITS=("ATTRIBUTED_CREDITS", "sum"))
                .reset_index()
            )
            agg["MODEL"] = label
            comparison_rows.append(agg)

    if comparison_rows:
        comparison = pd.concat(comparison_rows, ignore_index=True)
        bars = (
            alt.Chart(comparison)
            .mark_bar()
            .encode(
                x=alt.X("CREDITS:Q", title="Total Attributed Credits"),
                y=alt.Y("PROCESS_GROUP_NAME:N", title="Connector", sort="-x"),
                color=alt.Color("MODEL:N", title="Model", scale=alt.Scale(range=SNOWFLAKE_COLORS)),
                row=alt.Row("MODEL:N", title="Model"),
                tooltip=[
                    "PROCESS_GROUP_NAME:N",
                    "MODEL:N",
                    alt.Tooltip("CREDITS:Q", format=",.6f"),
                ],
            )
            .properties(height=max(200, len(comparison["PROCESS_GROUP_NAME"].unique()) * 60))
        )
        st.altair_chart(bars, use_container_width=True)


elif page == "⚖️ Reconciliation":
    st.title("⚖️ Credit reconciliation & validation")

    st.subheader("SPCS Pool-Level Credits")
    if spcs_metering_df.empty:
        st.info("No SPCS metering data available.")
    else:
        sm = spcs_metering_df.copy()
        sm["DAY"] = pd.to_datetime(sm["DAY"], utc=True).dt.tz_localize(None).dt.normalize()
        is_ctrl = sm["POOL_NAME"].str.contains("CONTROL", case=False, na=False)
        pool_daily = (
            sm[~is_ctrl].groupby(["DAY", "POOL_NAME"])
            .agg(POOL_CREDITS=("CREDITS", "sum"))
            .reset_index()
        )

        if not spcs_detail.empty:
            st.caption("Attributed runtime credits vs actual compute pool credits from METERING_HISTORY")
            sd = spcs_detail.copy()
            sd["DAY"] = pd.to_datetime(sd["HOUR"], utc=True).dt.tz_localize(None).dt.normalize()
            attributed_pool = (
                sd.groupby(["DAY", "POOL_NAME"])
                .agg(ATTRIBUTED_CREDITS=("CREDITS", "sum"))
                .reset_index()
            )
            recon = pool_daily.merge(attributed_pool, on=["DAY", "POOL_NAME"], how="outer").fillna(0)
            recon["DRIFT"] = recon["POOL_CREDITS"] - recon["ATTRIBUTED_CREDITS"]
            recon["DRIFT_PCT"] = (
                recon["DRIFT"].abs() / recon["POOL_CREDITS"].replace(0, float("nan")) * 100
            ).round(2)
            recon_display = recon.sort_values(["DAY", "POOL_NAME"], ascending=[False, True])
            st.dataframe(recon_display, use_container_width=True, height=_df_height(recon_display))

            drift_alert = recon[recon["DRIFT_PCT"] > 1]
            if not drift_alert.empty:
                st.warning(
                    f"{len(drift_alert)} day/pool combinations have >1% attribution drift. "
                    "This may indicate runtimes missing from the mapping."
                )
            else:
                st.success("All pool-level attributions are within 1% tolerance.")
        else:
            st.caption("Raw pool-level credits (runtime attribution requires event table access)")
            pool_daily_display = pool_daily.sort_values("DAY", ascending=False)
            st.dataframe(pool_daily_display, use_container_width=True, height=_df_height(pool_daily_display))

    st.divider()

    st.subheader("BYOC Credit Reconciliation")
    st.caption("Runtime credits from OPENFLOW_USAGE_HISTORY (direct, no estimation needed)")
    if not byoc_df.empty:
        byoc_daily_recon = byoc_df.groupby("DAY").agg(TOTAL_CREDITS=("CREDITS", "sum")).reset_index()
        byoc_display = byoc_daily_recon.sort_values("DAY", ascending=False)
        st.dataframe(byoc_display, use_container_width=True, height=_df_height(byoc_display))
        st.success("BYOC credits are sourced directly from OPENFLOW_USAGE_HISTORY - no estimation involved.")
    else:
        st.info("No BYOC data in the selected range.")

    st.divider()

    st.subheader("SPCS Control Pool Overhead")
    st.caption("Credits consumed by INTERNAL_OPENFLOW_0_CONTROL_POOL (infrastructure, not attributed to runtimes)")
    if not spcs_metering_df.empty:
        control = spcs_metering_df[spcs_metering_df["POOL_NAME"].str.contains("CONTROL", case=False, na=False)]
        if not control.empty:
            control_daily = control.groupby("DAY").agg(CREDITS=("CREDITS", "sum")).reset_index()
            c1, c2 = st.columns([1, 2])
            with c1:
                st.metric("Total Control Pool Credits", f"{control_daily['CREDITS'].sum():,.2f}")
            with c2:
                chart = (
                    alt.Chart(_fmt_day(control_daily))
                    .mark_bar(color="#29B5E8")
                    .encode(
                        x=alt.X("DAY:O", title="Date", sort=None),
                        y=alt.Y("CREDITS:Q", title="Credits"),
                        tooltip=["DAY:O", alt.Tooltip("CREDITS:Q", format=",.4f")],
                    )
                    .properties(height=200)
                )
                st.altair_chart(chart, use_container_width=True)
        else:
            st.info("No control pool charges found.")
    else:
        st.info("No SPCS metering data.")

    st.divider()

    st.subheader("SQL Model Objects")
    ctx_db = session.sql("SELECT CURRENT_DATABASE()").collect()[0][0]
    ctx_schema = session.sql("SELECT CURRENT_SCHEMA()").collect()[0][0]
    st.caption(f"Target schema: {ctx_db}.{ctx_schema}")
    st.markdown(f"""
**Views:** `RUNTIME_CREDITS`, `SPCS_RUNTIME_CREDITS`, `BYOC_RUNTIME_CREDITS`, `CONNECTOR_CREDITS_WEIGHTED`, `RECONCILIATION_*`

**Auto-refresh mapping:**
```sql
CALL {ctx_db}.{ctx_schema}.REFRESH_RUNTIME_POOL_MAPPING();
```

Currently using event table: `{EVENT_TABLE}`
""")
