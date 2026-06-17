"""
dashboard.py — Live Order Metrics Dashboard
============================================
Reads from PostgreSQL (written by Spark Streaming) and
displays live e-commerce order metrics. Auto-refreshes every 5 seconds.

Run:
    pip install streamlit psycopg2-binary pandas plotly
    streamlit run dashboard.py
"""

import time
import pandas as pd
import streamlit as st
import plotly.express as px
import plotly.graph_objects as go
import psycopg2
from psycopg2.extras import RealDictCursor
from datetime import datetime

st.set_page_config(
    page_title="Live Order Stream Dashboard",
    page_icon="📦",
    layout="wide",
    initial_sidebar_state="collapsed",
)

# ── DB connection ──────────────────────────────────────────────────────────
DB_CONFIG = {
    "host":     "localhost",
    "port":     5433,
    "dbname":   "orders_db",
    "user":     "streaming",
    "password": "streaming123",
}

REFRESH_INTERVAL = 5   # seconds


@st.cache_resource
def get_connection():
    return psycopg2.connect(**DB_CONFIG)


def query(sql: str) -> pd.DataFrame:
    try:
        conn = psycopg2.connect(**DB_CONFIG)
        df   = pd.read_sql(sql, conn)
        conn.close()
        return df
    except Exception as e:
        st.error(f"DB error: {e}")
        return pd.DataFrame()


# ── Header ─────────────────────────────────────────────────────────────────
st.title("📦 Live E-commerce Order Stream")
st.caption(
    f"Real-time pipeline: Python Producer → Kafka → PySpark Structured Streaming → PostgreSQL  |  "
    f"Auto-refreshes every {REFRESH_INTERVAL}s  |  Last updated: {datetime.now().strftime('%H:%M:%S')}"
)
st.divider()

# ── KPI row ────────────────────────────────────────────────────────────────
kpi_df = query("""
    SELECT
        COUNT(*)                        AS total_orders,
        COALESCE(SUM(total_amount), 0)  AS total_revenue,
        COALESCE(AVG(total_amount), 0)  AS avg_order_value,
        COALESCE(MAX(total_amount), 0)  AS max_order_value,
        COUNT(DISTINCT customer_id)     AS unique_customers,
        COUNT(DISTINCT country)         AS countries
    FROM orders
""")

if not kpi_df.empty and kpi_df["total_orders"].iloc[0] > 0:
    k = kpi_df.iloc[0]
    c1, c2, c3, c4, c5, c6 = st.columns(6)
    c1.metric("Total orders",      f"{int(k['total_orders']):,}")
    c2.metric("Total revenue",     f"${float(k['total_revenue']):,.2f}")
    c3.metric("Avg order value",   f"${float(k['avg_order_value']):.2f}")
    c4.metric("Largest order",     f"${float(k['max_order_value']):.2f}")
    c5.metric("Unique customers",  f"{int(k['unique_customers']):,}")
    c6.metric("Countries",         f"{int(k['countries'])}")
else:
    st.info("⏳ Waiting for first orders to arrive from the Kafka stream...")
    st.stop()

st.divider()

# ── Main charts ────────────────────────────────────────────────────────────
col_left, col_right = st.columns(2)

with col_left:
    # Revenue by category
    cat_df = query("""
        SELECT category, total_revenue, order_count
        FROM revenue_by_category
        ORDER BY total_revenue DESC
    """)
    if not cat_df.empty:
        fig = px.bar(
            cat_df,
            x="total_revenue", y="category",
            orientation="h",
            title="Revenue by product category",
            labels={"total_revenue": "Revenue ($)", "category": "Category"},
            color="total_revenue",
            color_continuous_scale="Teal",
            text=cat_df["total_revenue"].apply(lambda x: f"${x:,.0f}"),
        )
        fig.update_traces(textposition="outside")
        fig.update_layout(
            height=350, showlegend=False,
            coloraxis_showscale=False,
            plot_bgcolor="white", paper_bgcolor="white",
        )
        st.plotly_chart(fig, use_container_width=True)

with col_right:
    # Revenue by country
    country_df = query("""
        SELECT country, total_revenue, order_count
        FROM revenue_by_country
        ORDER BY total_revenue DESC
        LIMIT 10
    """)
    if not country_df.empty:
        fig2 = px.bar(
            country_df,
            x="total_revenue", y="country",
            orientation="h",
            title="Revenue by country (top 10)",
            labels={"total_revenue": "Revenue ($)", "country": "Country"},
            color="total_revenue",
            color_continuous_scale="Purples",
            text=country_df["total_revenue"].apply(lambda x: f"${x:,.0f}"),
        )
        fig2.update_traces(textposition="outside")
        fig2.update_layout(
            height=350, showlegend=False,
            coloraxis_showscale=False,
            plot_bgcolor="white", paper_bgcolor="white",
        )
        st.plotly_chart(fig2, use_container_width=True)

st.divider()

# ── Order volume over time ─────────────────────────────────────────────────
timeline_df = query("""
    SELECT
        DATE_TRUNC('minute', event_timestamp) AS minute,
        COUNT(*)                               AS orders,
        SUM(total_amount)                      AS revenue
    FROM orders
    GROUP BY 1
    ORDER BY 1
""")

if not timeline_df.empty and len(timeline_df) > 1:
    fig3 = px.line(
        timeline_df,
        x="minute", y="orders",
        title="Order volume over time (per minute)",
        labels={"minute": "Time", "orders": "Orders"},
        markers=True,
    )
    fig3.update_traces(line_color="#1D9E75", marker_color="#1D9E75")
    fig3.update_layout(
        height=280, plot_bgcolor="white", paper_bgcolor="white"
    )
    st.plotly_chart(fig3, use_container_width=True)

# ── Payment methods and order status ──────────────────────────────────────
col3, col4 = st.columns(2)

with col3:
    pay_df = query("""
        SELECT payment_method, COUNT(*) AS count
        FROM orders GROUP BY 1 ORDER BY 2 DESC
    """)
    if not pay_df.empty:
        fig4 = px.pie(
            pay_df, values="count", names="payment_method",
            title="Payment methods",
            color_discrete_sequence=px.colors.sequential.Teal,
        )
        fig4.update_layout(height=280)
        st.plotly_chart(fig4, use_container_width=True)

with col4:
    status_df = query("""
        SELECT order_status, COUNT(*) AS count
        FROM orders GROUP BY 1
    """)
    if not status_df.empty:
        fig5 = px.pie(
            status_df, values="count", names="order_status",
            title="Order status breakdown",
            color_discrete_sequence=["#1D9E75", "#534AB7", "#BA7517"],
        )
        fig5.update_layout(height=280)
        st.plotly_chart(fig5, use_container_width=True)

st.divider()

# ── Latest 20 orders ───────────────────────────────────────────────────────
st.subheader("Latest orders (live feed)")
latest_df = query("""
    SELECT
        order_id, customer_id, product, category,
        quantity, total_amount, payment_method,
        country, order_status, event_timestamp
    FROM orders
    ORDER BY event_timestamp DESC
    LIMIT 20
""")
if not latest_df.empty:
    st.dataframe(
        latest_df.rename(columns={
            "order_id":        "Order ID",
            "customer_id":     "Customer",
            "product":         "Product",
            "category":        "Category",
            "quantity":        "Qty",
            "total_amount":    "Amount ($)",
            "payment_method":  "Payment",
            "country":         "Country",
            "order_status":    "Status",
            "event_timestamp": "Timestamp",
        }),
        use_container_width=True,
        height=420,
        hide_index=True,
    )

# ── Auto-refresh ───────────────────────────────────────────────────────────
st.caption(f"Refreshing in {REFRESH_INTERVAL} seconds...")
time.sleep(REFRESH_INTERVAL)
st.rerun()
