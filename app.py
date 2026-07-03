"""
Pipeline Health & Execution Monitor
------------------------------------
Rebuilt Streamlit dashboard (originally ran as Streamlit-in-Snowflake).
Deployable to Render, Streamlit Community Cloud, or any host that runs Python.

Reads Snowflake credentials from environment variables (Render) or
st.secrets (Streamlit Cloud) -- see README.md for setup instructions.
"""

import os
from datetime import datetime

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from streamlit_autorefresh import st_autorefresh
import snowflake.connector

# =====================================================================
# CONFIG -- edit these two things to match your real Snowflake objects
# =====================================================================

# Confirmed from your actual DDL: this is the real logging table.
TASK_LOG_TABLE = os.environ.get("TASK_LOG_TABLE", "IB_SILVER_DB.SCH_DIMENSIONS.PIPELINE_EXECUTION_LOG")

# NOTE on GROUP_NAME: your screenshot's Run Log shows GROUP_1/GROUP_2/GROUP_3
# (dependency tiers), but PIPELINE_EXECUTION_LOG only stores PIPELINE_NAME
# ('SILVER'/'GOLD'). There's no column in your DDL that stores the tier
# number, so this app shows PIPELINE_NAME under that header for now. If you
# want true GROUP_1/2/3 values, you'd need to add a GROUP_TIER column to
# PIPELINE_EXECUTION_LOG and populate it in POPULATE_EXECUTION_LOG() based
# on each task's position in the DAG -- happy to write that migration if
# you want it.

# Buttons on the "Run Pipelines" page. Each entry runs `EXECUTE TASK <name>`
# by default. If a given item is actually a stored procedure / plain SQL
# script rather than a Snowflake Task, change its "mode" to "sql" and set
# "sql" to the statement to run (e.g. "CALL MY_SCHEMA.SP_LOAD_DIM_DATE()").
PIPELINE_BUTTONS = {
    "SILVER PIPELINE": {
        "root": {"label": "Run TASK_SILVER_PIPELINE (entire graph)", "mode": "task", "target": "TASK_SILVER_PIPELINE"},
        "sections": {
            "Dimension Pipelines": [
                {"label": "DIM_DATE", "mode": "task", "target": "TASK_DIM_DATE"},
                {"label": "DIM_BUSINESS_PARTNER", "mode": "task", "target": "TASK_DIM_BUSINESS_PARTNER"},
                {"label": "DIM_DISTRIBUTOR", "mode": "task", "target": "TASK_DIM_DISTRIBUTOR"},
                {"label": "DIM_ROUTE", "mode": "task", "target": "TASK_DIM_ROUTE"},
                {"label": "DIM_SAP_PRODUCT", "mode": "task", "target": "TASK_DIM_SAP_PRODUCT"},
                {"label": "DIM_CORPORATION", "mode": "task", "target": "TASK_DIM_CORPORATION"},
                {"label": "DIM_JERICHO_DEALER", "mode": "task", "target": "TASK_DIM_JERICHO_DEALER"},
                {"label": "DIM_JERICHO_PRODUCT", "mode": "task", "target": "TASK_DIM_JERICHO_PRODUCT"},
                {"label": "DIM_SAP_DEALER", "mode": "task", "target": "TASK_DIM_SAP_DEALER"},
            ],
            "Fact Pipelines": [
                {"label": "FACT_INVOICE", "mode": "task", "target": "TASK_FACT_INVOICE"},
                {"label": "FACT_INVOICE_ADJUSTMENT", "mode": "task", "target": "TASK_FACT_INVOICE_ADJUSTMENT"},
                {"label": "FACT_DELIVERY_ITEM", "mode": "task", "target": "TASK_FACT_DELIVERY_ITEM"},
                {"label": "FACT_SALES_ORDER_ITEM", "mode": "task", "target": "TASK_FACT_SALES_ORDER_ITEM"},
                {"label": "FACT_BILLING_ITEM", "mode": "task", "target": "TASK_FACT_BILLING_ITEM"},
            ],
        },
    },
    "GOLD PIPELINE": {
        "root": {"label": "Run TASK_GOLD_PIPELINE (entire graph)", "mode": "task", "target": "TASK_GOLD_PIPELINE"},
        "sections": {
            # Confirmed from your gold/sales/*.sql DAG script. Your screenshot showed
            # 12 Gold buttons across two sections with different names (e.g.
            # RPT_PARTNER_PERFORMANCE, AGG_SAP_JERICHO_DISCREPANCY) that don't appear
            # anywhere in the DDL you pasted -- that's likely an older/prod version of
            # the Gold DAG. Only these 6 are confirmed to exist right now. If your real
            # Gold pipeline has more tasks, paste that DDL too and I'll add them.
            "Sales Aggregations": [
                {"label": "AGG_DAILY_SALES", "mode": "task", "target": "TASK_AGG_DAILY_SALES"},
                {"label": "AGG_ORDER_METRICS", "mode": "task", "target": "TASK_AGG_ORDER_METRICS"},
                {"label": "AGG_MONTHLY_BILLING", "mode": "task", "target": "TASK_AGG_MONTHLY_BILLING"},
                {"label": "AGG_DEALER_SALES_SHARE", "mode": "task", "target": "TASK_AGG_DEALER_SALES_SHARE"},
                {"label": "AGG_REGIONAL_SALES", "mode": "task", "target": "TASK_AGG_REGIONAL_SALES"},
                {"label": "AGG_HOTSHOT_EXPOSURE", "mode": "task", "target": "TASK_AGG_HOTSHOT_EXPOSURE"},
            ],
        },
    },
}

# =====================================================================
# PAGE / THEME SETUP
# =====================================================================

st.set_page_config(
    page_title="Pipeline Monitoring",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded",
)

GREEN = "#1E5B33"
GREEN_LIGHT = "#2E8B4F"
RED = "#D9362E"
AMBER = "#E0A72E"

st.markdown(
    """
    <style>
    div[data-testid="stMetric"] {
        background-color: #FFFFFF;
        border: 1px solid #E2E2E2;
        border-radius: 8px;
        padding: 14px 16px 8px 16px;
    }
    div[data-testid="stMetricLabel"] { font-size: 0.75rem; letter-spacing: 0.04em; color: #6B7280; }
    </style>
    """,
    unsafe_allow_html=True,
)


def header_banner(title, subtitle, icon="📊"):
    st.markdown(
        f"""
        <div style="background-color:{GREEN};padding:22px 28px;border-radius:10px;margin-bottom:24px;">
            <div style="color:white;font-size:1.6rem;font-weight:700;">{icon} {title}</div>
            <div style="color:#D6E8DB;font-size:0.95rem;margin-top:4px;">{subtitle}</div>
        </div>
        """,
        unsafe_allow_html=True,
    )


# =====================================================================
# SNOWFLAKE CONNECTION
# =====================================================================

def get_secret(key: str, default=None):
    """Read from st.secrets first (Streamlit Cloud), then env vars (Render/others)."""
    try:
        if key in st.secrets:
            return st.secrets[key]
    except Exception:
        pass
    return os.environ.get(key, default)


@st.cache_resource(show_spinner=False)
def get_connection():
    return snowflake.connector.connect(
        account=get_secret("SNOWFLAKE_ACCOUNT"),
        user=get_secret("SNOWFLAKE_USER"),
        password=get_secret("SNOWFLAKE_PASSWORD"),
        role=get_secret("SNOWFLAKE_ROLE"),
        warehouse=get_secret("SNOWFLAKE_WAREHOUSE"),
        database=get_secret("SNOWFLAKE_DATABASE"),
        schema=get_secret("SNOWFLAKE_SCHEMA"),
        client_session_keep_alive=True,
    )


@st.cache_data(ttl=60, show_spinner=False)
def run_query(sql: str, params: tuple = None) -> pd.DataFrame:
    conn = get_connection()
    cur = conn.cursor()
    try:
        cur.execute(sql, params or ())
        cols = [c[0] for c in cur.description]
        rows = cur.fetchall()
        return pd.DataFrame(rows, columns=cols)
    finally:
        cur.close()


def execute_task(task_name: str):
    conn = get_connection()
    cur = conn.cursor()
    try:
        cur.execute(f"EXECUTE TASK {task_name}")
        return True, None
    except Exception as e:
        return False, str(e)
    finally:
        cur.close()


def execute_sql(sql: str):
    conn = get_connection()
    cur = conn.cursor()
    try:
        cur.execute(sql)
        return True, None
    except Exception as e:
        return False, str(e)
    finally:
        cur.close()


TIME_WINDOWS = {
    "Last 24 hours": 1,
    "Last 7 days": 7,
    "Last 14 days": 14,
    "Last 30 days": 30,
}


@st.cache_data(ttl=60, show_spinner=False)
def load_run_log(days: int, statuses: tuple, task_name: str) -> pd.DataFrame:
    where = ["RUN_TIMESTAMP >= DATEADD(day, -%s, CURRENT_TIMESTAMP())"]
    params = [days]

    if statuses:
        placeholders = ",".join(["%s"] * len(statuses))
        where.append(f"STATUS IN ({placeholders})")
        params.extend(statuses)

    if task_name and task_name != "All tasks":
        where.append("TASK_NAME = %s")
        params.append(task_name)

    sql = f"""
        SELECT
            RUN_TIMESTAMP,
            TASK_NAME,
            PIPELINE_NAME AS GROUP_NAME,
            STATUS,
            COALESCE(FAILED_STAGE, STAGE_SUMMARY, '—') AS STAGE_NAME
        FROM {TASK_LOG_TABLE}
        WHERE {" AND ".join(where)}
        ORDER BY RUN_TIMESTAMP DESC
        LIMIT 1000
    """
    return run_query(sql, tuple(params))


@st.cache_data(ttl=300, show_spinner=False)
def load_task_names() -> list:
    try:
        df = run_query(f"SELECT DISTINCT TASK_NAME FROM {TASK_LOG_TABLE} ORDER BY TASK_NAME")
        return df["TASK_NAME"].dropna().tolist()
    except Exception:
        return []


# =====================================================================
# PAGE: PIPELINE MONITOR
# =====================================================================

def page_pipeline_monitor():
    header_banner(
        "Pipeline Health & Execution Monitor",
        "IB SSOT · Silver Layer · Snowflake Task Graph",
        icon="🟢",
    )

    with st.sidebar:
        st.subheader("🔍 Filters")
        window_label = st.selectbox("Time window", list(TIME_WINDOWS.keys()), index=1)
        days = TIME_WINDOWS[window_label]

        all_statuses = ["SUCCEEDED", "FAILED", "FAILED_AND_AUTO_SUSPENDED", "SKIPPED"]
        statuses = st.multiselect(
            "Status", all_statuses,
            default=["SUCCEEDED", "FAILED", "FAILED_AND_AUTO_SUSPENDED"],
        )

        task_options = ["All tasks"] + load_task_names()
        task_name = st.selectbox("Task name", task_options, index=0)

        st.divider()
        auto_refresh = st.toggle("Auto-refresh (60s)", value=False)
        if st.button("🔄 Refresh now", use_container_width=True):
            st.cache_data.clear()
            st.rerun()

    if auto_refresh:
        st_autorefresh(interval=60_000, key="pipeline_monitor_autorefresh")

    try:
        df = load_run_log(days, tuple(statuses), task_name)
    except Exception as e:
        st.error(
            "Couldn't reach Snowflake or query the task log table. "
            f"Check your connection secrets and that TASK_LOG_TABLE (`{TASK_LOG_TABLE}`) is correct.\n\n"
            f"Details: {e}"
        )
        return

    if df.empty:
        st.info("No runs found for the selected filters.")
        return

    total_runs = len(df)
    failed = int((df["STATUS"] == "FAILED").sum())
    succeeded = int((df["STATUS"] == "SUCCEEDED").sum())
    success_rate = f"{(succeeded / total_runs * 100):.1f}%" if total_runs else "—"
    last_run = pd.to_datetime(df["RUN_TIMESTAMP"]).max()
    last_run_str = last_run.strftime("%d-%m-%Y %H:%M:%S") if pd.notnull(last_run) else "—"

    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("TOTAL RUNS", f"{total_runs:,}")
    c2.metric("FAILED", f"{failed:,}")
    c3.metric("SUCCEEDED", f"{succeeded:,}")
    c4.metric("SUCCESS RATE", success_rate)
    c5.metric("LAST RUN", last_run_str)

    st.write("")
    col_left, col_right = st.columns(2)

    status_colors = {"SUCCEEDED": GREEN_LIGHT, "FAILED": RED, "FAILED_AND_AUTO_SUSPENDED": AMBER, "SKIPPED": "#9CA3AF"}

    with col_left:
        st.markdown("**STATUS BREAKDOWN**")
        status_counts = df["STATUS"].value_counts().reset_index()
        status_counts.columns = ["STATUS", "COUNT"]
        fig = go.Figure(
            data=[
                go.Pie(
                    labels=status_counts["STATUS"],
                    values=status_counts["COUNT"],
                    hole=0.6,
                    marker=dict(colors=[status_colors.get(s, "#999") for s in status_counts["STATUS"]]),
                )
            ]
        )
        fig.update_layout(margin=dict(t=10, b=10, l=10, r=10), showlegend=True, height=360)
        st.plotly_chart(fig, use_container_width=True)

    with col_right:
        st.markdown("**DAILY RUN TREND**")
        trend = df.copy()
        trend["RUN_DATE"] = pd.to_datetime(trend["RUN_TIMESTAMP"]).dt.date
        daily = trend.groupby(["RUN_DATE", "STATUS"]).size().reset_index(name="COUNT")
        fig2 = px.line(
            daily, x="RUN_DATE", y="COUNT", color="STATUS", markers=True,
            color_discrete_map=status_colors,
        )
        fig2.update_layout(margin=dict(t=10, b=10, l=10, r=10), height=360, xaxis_title="Date", yaxis_title="Task Executions")
        st.plotly_chart(fig2, use_container_width=True)

    st.write("")
    col_log, col_bar = st.columns([3, 2])

    with col_log:
        st.markdown("**RUN LOG**")
        st.dataframe(
            df[["RUN_TIMESTAMP", "TASK_NAME", "GROUP_NAME", "STATUS", "STAGE_NAME"]],
            use_container_width=True,
            height=420,
            hide_index=True,
        )

    with col_bar:
        st.markdown("**RUNS BY TASK**")
        by_task = df["TASK_NAME"].value_counts().reset_index()
        by_task.columns = ["TASK_NAME", "COUNT"]
        by_task = by_task.sort_values("COUNT", ascending=True)
        fig3 = px.bar(by_task, x="COUNT", y="TASK_NAME", orientation="h", color_discrete_sequence=[GREEN_LIGHT])
        fig3.update_layout(margin=dict(t=10, b=10, l=10, r=10), height=420, yaxis_title="", xaxis_title="")
        st.plotly_chart(fig3, use_container_width=True)


# =====================================================================
# PAGE: RUN PIPELINES
# =====================================================================

def _run_button(item, key_prefix):
    key = f"{key_prefix}_{item['target']}"
    if st.button(f"▶️ {item['label']}", key=key, use_container_width=True):
        with st.spinner(f"Running {item['label']}..."):
            if item["mode"] == "task":
                ok, err = execute_task(item["target"])
            else:
                ok, err = execute_sql(item["target"])
        if ok:
            st.success(f"{item['label']} started successfully.")
        else:
            st.error(f"Failed to run {item['label']}: {err}")


def page_run_pipelines():
    header_banner("Run Pipelines", "IB SSOT · Trigger Pipeline Tasks Manually", icon="🚀")

    st.markdown(
        "Click a button below to manually execute a pipeline. **Root tasks** use "
        "`EXECUTE TASK`; child pipelines run their SQL scripts directly."
    )
    st.write("")

    col_silver, col_gold = st.columns(2)

    for col, (pipeline_name, config) in zip((col_silver, col_gold), PIPELINE_BUTTONS.items()):
        with col:
            icon = "🥈" if "SILVER" in pipeline_name else "🥇"
            st.markdown(f"### {icon} {pipeline_name}")
            _run_button(config["root"], key_prefix="root")
            st.write("")
            for section_title, items in config["sections"].items():
                st.markdown(f"**{section_title}**")
                sub_cols = st.columns(2)
                for i, item in enumerate(items):
                    with sub_cols[i % 2]:
                        _run_button(item, key_prefix=section_title.replace(" ", "_"))
                st.write("")


# =====================================================================
# NAVIGATION
# =====================================================================

def main():
    st.sidebar.markdown("## 📈 Pipeline Monitor")
    page = st.sidebar.radio(
        "Navigate",
        ["Pipeline Monitor", "Run Pipelines"],
        label_visibility="collapsed",
    )
    st.sidebar.divider()

    if page == "Pipeline Monitor":
        page_pipeline_monitor()
    else:
        page_run_pipelines()


if __name__ == "__main__":
    main()