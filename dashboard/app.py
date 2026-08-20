#!/usr/bin/env python3
"""
dashboard/app.py
================
Streamlit Monitoring Dashboard for the MinIO + ClickHouse NYC Taxi Project

TABS:
  1. 📊 Data Explorer    — SQL query editor, results table
  2. 🗂️  Parts Monitor   — Live system.parts view, part merging visualization
  3. 🗜️  Codec Comparison — Compressed vs uncompressed size charts by column
  4. 📈 Analytics        — Zone heatmap, hourly trip counts from materialized views
  5. 🔍 EXPLAIN Viewer   — Paste a query, see formatted EXPLAIN output

USAGE:
  streamlit run dashboard/app.py
  # Then open http://localhost:8501
"""

import os
import time
from typing import Optional

import clickhouse_connect
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from plotly.subplots import make_subplots

# ============================================================
#  PAGE CONFIG
# ============================================================
st.set_page_config(
    page_title="NYC Taxi — ClickHouse Dashboard",
    page_icon="🚕",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ============================================================
#  CUSTOM CSS — Dark, premium look
# ============================================================
st.markdown("""
<style>
    /* Import Google Font */
    @import url('https://fonts.googleapis.com/css2?family=Inter:wght@300;400;500;600;700&display=swap');

    /* Global styles */
    html, body, [class*="css"] {
        font-family: 'Inter', sans-serif;
    }

    /* Dark background for main content */
    .stApp {
        background: linear-gradient(135deg, #0f0f1a 0%, #1a1a2e 50%, #16213e 100%);
        color: #e2e8f0;
    }

    /* Sidebar styling */
    [data-testid="stSidebar"] {
        background: linear-gradient(180deg, #1a1a2e 0%, #0f3460 100%);
        border-right: 1px solid rgba(99, 102, 241, 0.3);
    }

    /* Metric cards */
    [data-testid="metric-container"] {
        background: rgba(99, 102, 241, 0.1);
        border: 1px solid rgba(99, 102, 241, 0.3);
        border-radius: 12px;
        padding: 16px;
        backdrop-filter: blur(10px);
    }

    /* Tab styling */
    .stTabs [data-baseweb="tab-list"] {
        gap: 8px;
        background: rgba(15, 15, 26, 0.8);
        border-radius: 12px;
        padding: 4px;
    }
    .stTabs [data-baseweb="tab"] {
        border-radius: 8px;
        color: #94a3b8;
        font-weight: 500;
    }
    .stTabs [aria-selected="true"] {
        background: linear-gradient(135deg, #6366f1, #8b5cf6) !important;
        color: white !important;
    }

    /* Code blocks */
    .stCodeBlock {
        border-radius: 8px;
        border: 1px solid rgba(99, 102, 241, 0.2);
    }

    /* Buttons */
    .stButton > button {
        background: linear-gradient(135deg, #6366f1, #8b5cf6);
        color: white;
        border: none;
        border-radius: 8px;
        font-weight: 600;
        transition: all 0.2s ease;
    }
    .stButton > button:hover {
        transform: translateY(-1px);
        box-shadow: 0 4px 20px rgba(99, 102, 241, 0.4);
    }

    /* Data tables */
    [data-testid="stDataFrame"] {
        border-radius: 8px;
        overflow: hidden;
        border: 1px solid rgba(99, 102, 241, 0.2);
    }

    /* Info/success boxes */
    .stSuccess {
        background: rgba(16, 185, 129, 0.1);
        border-left-color: #10b981;
    }
    .stError {
        background: rgba(239, 68, 68, 0.1);
        border-left-color: #ef4444;
    }

    /* Header gradient text */
    .gradient-text {
        background: linear-gradient(135deg, #6366f1, #a78bfa, #60a5fa);
        -webkit-background-clip: text;
        -webkit-text-fill-color: transparent;
        font-weight: 700;
    }

    /* Status badge */
    .status-badge {
        display: inline-block;
        padding: 4px 12px;
        border-radius: 20px;
        font-size: 12px;
        font-weight: 600;
    }
    .status-ok { background: rgba(16,185,129,0.2); color: #10b981; border: 1px solid #10b981; }
    .status-warn { background: rgba(245,158,11,0.2); color: #f59e0b; border: 1px solid #f59e0b; }
    .status-err { background: rgba(239,68,68,0.2); color: #ef4444; border: 1px solid #ef4444; }
</style>
""", unsafe_allow_html=True)

# ============================================================
#  PLOTLY DARK THEME
# ============================================================
PLOTLY_THEME = dict(
    template="plotly_dark",
    paper_bgcolor="rgba(0,0,0,0)",
    plot_bgcolor="rgba(0,0,0,0)",
    font=dict(family="Inter", color="#e2e8f0"),
)

COLOR_SEQ = ["#6366f1", "#8b5cf6", "#60a5fa", "#34d399", "#f59e0b", "#f87171"]

# ============================================================
#  CLICKHOUSE CONNECTION (cached)
# ============================================================
@st.cache_resource(show_spinner=False)
def get_ch_client():
    return clickhouse_connect.get_client(
        host=os.getenv("CH_HOST", "localhost"),
        port=int(os.getenv("CH_HTTP_PORT", "8123")),
        username=os.getenv("CH_USER", "default"),
        password=os.getenv("CLICKHOUSE_DEFAULT_PASSWORD", ""),
        database="nyc_taxi",
        connect_timeout=10,
    )

def run_query(sql: str, params: Optional[dict] = None) -> pd.DataFrame:
    """Execute a ClickHouse query and return a DataFrame."""
    client = get_ch_client()
    result = client.query(sql, parameters=params or {})
    return pd.DataFrame(result.result_rows, columns=result.column_names)

def check_connection() -> tuple[bool, str]:
    """Check ClickHouse connectivity and return (ok, message)."""
    try:
        client = get_ch_client()
        version = client.query("SELECT version()").first_row[0]
        return True, f"ClickHouse {version}"
    except Exception as e:
        return False, str(e)

# ============================================================
#  SIDEBAR
# ============================================================
with st.sidebar:
    st.markdown('<h2 class="gradient-text">🚕 NYC Taxi Warehouse</h2>', unsafe_allow_html=True)
    st.markdown("---")

    # Connection status
    ok, msg = check_connection()
    if ok:
        st.markdown(f'<span class="status-badge status-ok">● Connected</span>', unsafe_allow_html=True)
        st.caption(msg)
    else:
        st.markdown(f'<span class="status-badge status-err">● Disconnected</span>', unsafe_allow_html=True)
        st.error(f"Cannot connect: {msg}")

    st.markdown("---")

    # Quick stats
    st.markdown("**Quick Stats**")
    try:
        stats = run_query("""
            SELECT
                formatReadableQuantity(sum(rows))           AS total_rows,
                formatReadableSize(sum(bytes_on_disk))      AS disk_size,
                count(DISTINCT partition)                   AS partitions
            FROM system.parts
            WHERE database='nyc_taxi' AND table='yellow_trips_raw' AND active=1
        """)
        if not stats.empty:
            row = stats.iloc[0]
            st.metric("Total Rows", row["total_rows"])
            st.metric("Disk Size", row["disk_size"])
            st.metric("Partitions", row["partitions"])
    except Exception:
        st.caption("No data loaded yet")

    st.markdown("---")
    st.markdown("**Services**")
    st.markdown("🗄️ [MinIO Console](http://localhost:9001)")
    st.markdown("🔗 [ClickHouse HTTP](http://localhost:8123/play)")
    st.markdown("---")
    st.caption("Auto-refresh every 30s")
    if st.button("🔄 Refresh"):
        st.cache_data.clear()
        st.rerun()

# ============================================================
#  HEADER
# ============================================================
st.markdown('<h1 class="gradient-text">NYC Taxi Data Warehouse</h1>', unsafe_allow_html=True)
st.markdown("*MinIO + ClickHouse • December 2025 & January 2026*")
st.markdown("---")

# ============================================================
#  TABS
# ============================================================
tab1, tab2, tab3, tab4, tab5 = st.tabs([
    "📊 Data Explorer",
    "🗂️ Parts Monitor",
    "🗜️ Codec Comparison",
    "📈 Analytics",
    "🔍 EXPLAIN Viewer",
])


# ════════════════════════════════════════════════════════════════
# TAB 1 — Data Explorer
# ════════════════════════════════════════════════════════════════
with tab1:
    st.subheader("SQL Query Explorer")
    st.markdown("Run any query against the `nyc_taxi` database.")

    # Preset queries
    presets = {
        "Select a preset...": "",
        "Row counts by month": """
SELECT
    toYYYYMM(tpep_pickup_datetime)  AS month,
    count()                          AS trips,
    round(avg(fare_amount), 2)       AS avg_fare,
    round(avg(trip_distance), 2)     AS avg_distance_mi
FROM nyc_taxi.yellow_trips_raw
GROUP BY month
ORDER BY month
        """.strip(),
        "Top 10 pickup zones by revenue": """
SELECT
    pu_location_id,
    count()                     AS trips,
    round(sum(fare_amount), 2)  AS total_fare,
    round(avg(tip_amount), 2)   AS avg_tip
FROM nyc_taxi.yellow_trips_raw
GROUP BY pu_location_id
ORDER BY total_fare DESC
LIMIT 10
        """.strip(),
        "Hourly trip pattern (Dec 2025)": """
SELECT
    toHour(tpep_pickup_datetime)  AS hour_of_day,
    count()                        AS trips,
    round(avg(fare_amount), 2)     AS avg_fare
FROM nyc_taxi.yellow_trips_raw
WHERE toYYYYMM(tpep_pickup_datetime) = 202512
GROUP BY hour_of_day
ORDER BY hour_of_day
        """.strip(),
        "Payment type distribution": """
SELECT
    payment_type,
    count()                         AS trips,
    round(count() * 100.0 / sum(count()) OVER (), 2) AS pct
FROM nyc_taxi.yellow_trips_raw
GROUP BY payment_type
ORDER BY trips DESC
        """.strip(),
        "System parts overview": """
SELECT
    partition,
    count()                             AS part_count,
    sum(rows)                           AS total_rows,
    formatReadableSize(sum(bytes_on_disk)) AS disk_size,
    max(modification_time)              AS last_modified
FROM system.parts
WHERE database='nyc_taxi' AND table='yellow_trips_raw' AND active=1
GROUP BY partition
ORDER BY partition
        """.strip(),
    }

    selected_preset = st.selectbox("Quick presets:", list(presets.keys()))
    default_sql = presets[selected_preset] if selected_preset != "Select a preset..." else "SELECT count() FROM nyc_taxi.yellow_trips_raw"

    query = st.text_area("SQL Query:", value=default_sql, height=180,
                         placeholder="SELECT count() FROM nyc_taxi.yellow_trips_raw")

    col_run, col_limit = st.columns([1, 3])
    with col_run:
        run_btn = st.button("▶ Run Query", key="run_query", use_container_width=True)
    with col_limit:
        row_limit = st.slider("Max rows to display:", 10, 10000, 1000, step=10)

    if run_btn and query.strip():
        with st.spinner("Executing..."):
            try:
                t0 = time.perf_counter()
                df = run_query(query)
                elapsed = time.perf_counter() - t0

                st.success(f"✓ {len(df):,} rows returned in {elapsed:.3f}s")
                display_df = df.head(row_limit)
                st.dataframe(display_df, use_container_width=True, height=400)

                # Auto-chart if 2 columns (x, y)
                if len(df.columns) == 2:
                    try:
                        fig = px.bar(df, x=df.columns[0], y=df.columns[1],
                                     color_discrete_sequence=COLOR_SEQ,
                                     **PLOTLY_THEME)
                        st.plotly_chart(fig, use_container_width=True)
                    except Exception:
                        pass

                # Download CSV
                csv = df.to_csv(index=False)
                st.download_button("⬇ Download CSV", csv, "query_results.csv", "text/csv")

            except Exception as e:
                st.error(f"Query failed: {e}")


# ════════════════════════════════════════════════════════════════
# TAB 2 — Parts Monitor
# ════════════════════════════════════════════════════════════════
with tab2:
    st.subheader("🗂️ MergeTree Parts Monitor")
    st.markdown("""
    > **What are parts?** Every INSERT creates a new "part" — a sorted, immutable directory on disk.
    > ClickHouse merges parts in the background. Monitoring parts shows your table's health.
    > **Too many small parts** = slow queries and heavy I/O. Target: < 20 active parts per partition.
    """)

    try:
        parts_df = run_query("""
            SELECT
                database,
                table,
                partition,
                name,
                rows,
                formatReadableSize(bytes_on_disk)       AS disk_size,
                bytes_on_disk                            AS bytes_raw,
                formatReadableSize(data_compressed_bytes)   AS compressed,
                formatReadableSize(data_uncompressed_bytes) AS uncompressed,
                round(data_uncompressed_bytes / greatest(data_compressed_bytes,1), 2) AS ratio,
                active,
                toRelativeHourNum(now()) - toRelativeHourNum(modification_time) AS hours_old,
                level
            FROM system.parts
            WHERE database = 'nyc_taxi'
            ORDER BY table, partition, name
        """)

        if parts_df.empty:
            st.info("No parts found. Load data first.")
        else:
            # Summary metrics
            active_parts = parts_df[parts_df["active"] == 1]
            col1, col2, col3, col4 = st.columns(4)
            col1.metric("Active Parts", len(active_parts))
            col2.metric("Total Tables", active_parts["table"].nunique())
            col3.metric("Partitions", active_parts["partition"].nunique())
            col4.metric("Total Rows", f"{active_parts['rows'].sum():,}")

            # Parts per table chart
            per_table = active_parts.groupby("table").agg(
                part_count=("name", "count"),
                total_rows=("rows", "sum"),
                total_bytes=("bytes_raw", "sum"),
            ).reset_index()

            fig = make_subplots(
                rows=1, cols=2,
                subplot_titles=["Parts per Table", "Disk Size per Table (MB)"]
            )
            fig.add_trace(
                go.Bar(x=per_table["table"], y=per_table["part_count"],
                       marker_color="#6366f1", name="Parts"),
                row=1, col=1
            )
            fig.add_trace(
                go.Bar(x=per_table["table"],
                       y=(per_table["total_bytes"] / 1024**2).round(2),
                       marker_color="#8b5cf6", name="MB"),
                row=1, col=2
            )
            fig.update_layout(showlegend=False, height=300, **PLOTLY_THEME)
            st.plotly_chart(fig, use_container_width=True)

            # Raw parts table
            st.markdown("**All Parts Detail**")
            display_cols = ["table", "partition", "name", "rows", "disk_size",
                            "compressed", "uncompressed", "ratio", "active", "level"]
            st.dataframe(
                active_parts[[c for c in display_cols if c in active_parts.columns]],
                use_container_width=True,
                height=350,
            )

    except Exception as e:
        st.error(f"Error loading parts: {e}")

    # Merge button
    st.markdown("---")
    st.markdown("**Force Merge** *(dev only — never use in production under load)*")
    merge_table = st.selectbox("Table to optimize:", ["yellow_trips_raw", "zone_hour_agg", "daily_zone_revenue_mv_target"])
    if st.button(f"⚡ OPTIMIZE TABLE {merge_table} FINAL"):
        with st.spinner("Merging parts..."):
            try:
                client = get_ch_client()
                client.command(f"OPTIMIZE TABLE nyc_taxi.{merge_table} FINAL")
                st.success("✓ Merge complete. Refresh to see updated part count.")
            except Exception as e:
                st.error(f"Merge failed: {e}")


# ════════════════════════════════════════════════════════════════
# TAB 3 — Codec Comparison
# ════════════════════════════════════════════════════════════════
with tab3:
    st.subheader("🗜️ Column Compression Analysis")
    st.markdown("""
    Compare compression ratios across columns and codec variants.
    Run `python pipeline/03_codec_comparison.py` first to create the codec test tables.
    """)

    table_choice = st.selectbox(
        "Inspect table:",
        ["yellow_trips_raw", "codec_test_lz4", "codec_test_zstd1", "codec_test_zstd6"],
    )

    try:
        codec_df = run_query("""
            SELECT
                name,
                type,
                compression_codec,
                formatReadableSize(data_compressed_bytes)   AS compressed,
                formatReadableSize(data_uncompressed_bytes) AS uncompressed,
                data_compressed_bytes                        AS c_bytes,
                data_uncompressed_bytes                      AS u_bytes,
                round(data_uncompressed_bytes / greatest(data_compressed_bytes, 1), 2) AS ratio
            FROM system.columns
            WHERE database = 'nyc_taxi' AND table = {t:String}
            ORDER BY c_bytes DESC
        """, {"t": table_choice})

        if codec_df.empty:
            st.info(f"No data for table '{table_choice}'. Load data first.")
        else:
            # Top stats
            total_c = codec_df["c_bytes"].sum()
            total_u = codec_df["u_bytes"].sum()
            col1, col2, col3 = st.columns(3)
            col1.metric("Total Compressed", f"{total_c/1024**2:.1f} MB")
            col2.metric("Total Uncompressed", f"{total_u/1024**2:.1f} MB")
            col3.metric("Overall Ratio", f"{total_u/max(total_c,1):.2f}x")

            # Bar chart: compressed vs uncompressed per column
            fig = go.Figure()
            fig.add_trace(go.Bar(
                name="Uncompressed",
                x=codec_df["name"],
                y=(codec_df["u_bytes"] / 1024**2).round(2),
                marker_color="#6366f1",
            ))
            fig.add_trace(go.Bar(
                name="Compressed",
                x=codec_df["name"],
                y=(codec_df["c_bytes"] / 1024**2).round(2),
                marker_color="#34d399",
            ))
            fig.update_layout(
                barmode="group",
                title=f"Column Sizes — {table_choice}",
                xaxis_title="Column",
                yaxis_title="Size (MB)",
                height=400,
                **PLOTLY_THEME,
            )
            st.plotly_chart(fig, use_container_width=True)

            # Ratio heatmap
            fig2 = px.bar(
                codec_df, x="name", y="ratio",
                color="ratio",
                color_continuous_scale=["#ef4444", "#f59e0b", "#10b981"],
                labels={"ratio": "Compression Ratio", "name": "Column"},
                title="Compression Ratio per Column (higher = better compression)",
                **PLOTLY_THEME,
            )
            fig2.update_layout(height=300)
            st.plotly_chart(fig2, use_container_width=True)

            # Detail table
            st.dataframe(
                codec_df[["name", "type", "compression_codec", "compressed", "uncompressed", "ratio"]],
                use_container_width=True,
            )

    except Exception as e:
        st.error(f"Error: {e}")


# ════════════════════════════════════════════════════════════════
# TAB 4 — Analytics
# ════════════════════════════════════════════════════════════════
with tab4:
    st.subheader("📈 Analytics — NYC Taxi Insights")

    col_m1, col_m2 = st.columns(2)
    with col_m1:
        month_filter = st.multiselect(
            "Filter months:", ["202512", "202601"], default=["202512", "202601"]
        )
    with col_m2:
        top_n = st.slider("Top N zones:", 5, 50, 20)

    if not month_filter:
        st.warning("Select at least one month.")
    else:
        month_in = ", ".join(month_filter)

        # ── Chart 1: Hourly trip pattern ─────────────────────────
        st.markdown("#### ⏰ Hourly Trip Pattern")
        try:
            hourly_df = run_query(f"""
                SELECT
                    toHour(hour_bucket)             AS hour_of_day,
                    countMerge(trip_count_state)    AS trips,
                    round(avgMerge(avg_fare_state), 2) AS avg_fare
                FROM nyc_taxi.zone_hour_agg
                WHERE toYYYYMM(hour_bucket) IN ({month_in})
                GROUP BY hour_of_day
                ORDER BY hour_of_day
            """)

            if not hourly_df.empty:
                fig = make_subplots(specs=[[{"secondary_y": True}]])
                fig.add_trace(
                    go.Bar(x=hourly_df["hour_of_day"], y=hourly_df["trips"],
                           name="Trips", marker_color="#6366f1"),
                    secondary_y=False,
                )
                fig.add_trace(
                    go.Scatter(x=hourly_df["hour_of_day"], y=hourly_df["avg_fare"],
                               name="Avg Fare ($)", line=dict(color="#f59e0b", width=2),
                               mode="lines+markers"),
                    secondary_y=True,
                )
                fig.update_layout(
                    height=350,
                    xaxis_title="Hour of Day",
                    **PLOTLY_THEME,
                )
                fig.update_yaxes(title_text="Trip Count", secondary_y=False)
                fig.update_yaxes(title_text="Avg Fare ($)", secondary_y=True)
                st.plotly_chart(fig, use_container_width=True)
            else:
                st.info("No zone_hour_agg data. Ensure materialized view is populated (06_materialized_view.sql).")
        except Exception as e:
            st.warning(f"Hourly data unavailable: {e}")

        # ── Chart 2: Top zones by revenue ────────────────────────
        st.markdown("#### 🗺️ Top Pickup Zones by Revenue")
        try:
            zone_df = run_query(f"""
                SELECT
                    pu_location_id,
                    sum(trip_count)             AS trips,
                    sum(fare_amount_total)       AS revenue,
                    sum(tip_amount_total)        AS tips,
                    round(sum(tip_amount_total) / greatest(sum(fare_amount_total), 1) * 100, 1) AS tip_pct
                FROM nyc_taxi.daily_zone_revenue_mv_target
                WHERE toYYYYMM(trip_date) IN ({month_in})
                GROUP BY pu_location_id
                ORDER BY revenue DESC
                LIMIT {top_n}
            """)

            if not zone_df.empty:
                fig = px.bar(
                    zone_df,
                    x="pu_location_id", y="revenue",
                    color="tip_pct",
                    color_continuous_scale=["#6366f1", "#34d399"],
                    labels={"pu_location_id": "Zone ID", "revenue": "Revenue ($)", "tip_pct": "Tip %"},
                    title=f"Top {top_n} Pickup Zones by Total Revenue",
                    **PLOTLY_THEME,
                )
                fig.update_layout(height=400)
                st.plotly_chart(fig, use_container_width=True)
            else:
                st.info("No daily revenue data. Run SQL scripts 04 and 06 first.")
        except Exception as e:
            st.warning(f"Zone data unavailable: {e}")

        # ── Chart 3: Month comparison ─────────────────────────────
        st.markdown("#### 📅 Month-over-Month Comparison")
        try:
            mom_df = run_query(f"""
                SELECT
                    toYYYYMM(tpep_pickup_datetime)  AS month,
                    count()                          AS trips,
                    round(avg(fare_amount), 2)       AS avg_fare,
                    round(avg(trip_distance), 2)     AS avg_distance,
                    round(sum(total_amount), 2)      AS total_revenue
                FROM nyc_taxi.yellow_trips_raw
                WHERE toYYYYMM(tpep_pickup_datetime) IN ({month_in})
                GROUP BY month
                ORDER BY month
            """)
            if not mom_df.empty:
                mom_df["month"] = mom_df["month"].astype(str)
                fig = make_subplots(
                    rows=2, cols=2,
                    subplot_titles=["Total Trips", "Avg Fare ($)", "Avg Distance (mi)", "Total Revenue ($)"]
                )
                metrics = ["trips", "avg_fare", "avg_distance", "total_revenue"]
                positions = [(1,1), (1,2), (2,1), (2,2)]
                colors = COLOR_SEQ[:4]

                for metric, (r, c), color in zip(metrics, positions, colors):
                    fig.add_trace(
                        go.Bar(x=mom_df["month"], y=mom_df[metric],
                               marker_color=color, name=metric),
                        row=r, col=c,
                    )
                fig.update_layout(showlegend=False, height=500, **PLOTLY_THEME)
                st.plotly_chart(fig, use_container_width=True)
        except Exception as e:
            st.warning(f"MoM comparison unavailable: {e}")


# ════════════════════════════════════════════════════════════════
# TAB 5 — EXPLAIN Viewer
# ════════════════════════════════════════════════════════════════
with tab5:
    st.subheader("🔍 EXPLAIN Query Viewer")
    st.markdown("""
    Paste any SELECT query and inspect ClickHouse's query execution plan.
    Use this to understand **index usage**, **partition pruning**, and **mark skipping**.
    """)

    explain_type = st.radio(
        "EXPLAIN type:",
        ["PLAN", "PIPELINE", "ESTIMATE", "SYNTAX"],
        horizontal=True,
    )

    explain_query = st.text_area(
        "Query to explain:",
        value="""SELECT count(), avg(fare_amount)
FROM nyc_taxi.yellow_trips_raw
WHERE tpep_pickup_datetime BETWEEN '2025-12-01' AND '2025-12-31'
  AND pu_location_id = 132""",
        height=140,
    )

    type_help = {
        "PLAN":     "Logical query plan — what steps ClickHouse will execute",
        "PIPELINE": "Physical pipeline — threading and operator details",
        "ESTIMATE": "Row/mark estimates — KEY metric for index effectiveness",
        "SYNTAX":   "Normalized SQL — shows how ClickHouse parsed your query",
    }
    st.caption(f"💡 {type_help[explain_type]}")

    if st.button("🔍 Run EXPLAIN", key="run_explain"):
        full_sql = f"EXPLAIN {explain_type}\n{explain_query.strip()}"
        with st.spinner("Analyzing..."):
            try:
                client = get_ch_client()
                result = client.query(full_sql)
                explain_text = "\n".join(str(r[0]) for r in result.result_rows)

                st.code(explain_text, language="text")

                # Highlight key indicators
                st.markdown("---")
                st.markdown("**Reading the output:**")

                hints = []
                if "Marks:" in explain_text:
                    import re
                    marks = re.findall(r"Marks: (\d+)", explain_text)
                    if marks:
                        total_marks = sum(int(m) for m in marks)
                        hints.append(f"🎯 **{total_marks} granule(s) scanned** (each granule = 8,192 rows). "
                                     f"Lower is better — means more data was skipped.")
                if "Selected" in explain_text and "parts out of" in explain_text:
                    hints.append("✅ **Partition pruning active** — some partitions were skipped entirely.")
                if "FilterStep" in explain_text:
                    hints.append("⚡ **Filter pushed down** to storage layer — efficient.")
                if "AggregatingTransform" in explain_text:
                    hints.append("🔄 **Aggregation in pipeline** — data grouped before returning.")
                if "TwoLevel" in explain_text:
                    hints.append("⚠️ **Two-level aggregation** — high cardinality GROUP BY, may use more memory.")
                if "ReadFromMergeTree" in explain_text:
                    hints.append("📂 **Reading from MergeTree** — using sorted storage.")

                for hint in hints:
                    st.markdown(hint)

                if not hints:
                    st.info("Tip: Look for 'Marks' count in ESTIMATE mode for index effectiveness.")

            except Exception as e:
                st.error(f"EXPLAIN failed: {e}")
                st.code(full_sql)

# ============================================================
#  FOOTER
# ============================================================
st.markdown("---")
st.markdown(
    '<p style="text-align:center; color:#64748b; font-size:12px;">'
    "NYC Taxi Data Warehouse • MinIO + ClickHouse • Built with Streamlit"
    "</p>",
    unsafe_allow_html=True,
)
