"""PulseStream live analytics dashboard (Streamlit + Plotly).

Reads Gold-layer 5-minute tumbling window metrics from PostgreSQL. When
PostgreSQL is unavailable, falls back gracefully to local demo JSON files
produced by ``scripts/run_local_demo.py``.
"""

from __future__ import annotations

import json
import os
import sys
import time
from pathlib import Path

# Ensure repo root is on sys.path when launched via `streamlit run dashboard/app.py`
_ROOT = Path(__file__).resolve().parent.parent
if str(_ROOT) not in sys.path:
    sys.path.insert(0, str(_ROOT))

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from config.settings import load_settings

st.set_page_config(
    page_title="PulseStream — Real-Time Lakehouse Dashboard",
    page_icon="⚡",
    layout="wide",
)


def _load_from_postgres(dsn: str) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, str]:
    import psycopg2

    with psycopg2.connect(dsn) as conn:
        click_df = pd.read_sql(
            """
            SELECT * FROM gold_clickstream_5m
            ORDER BY window_end DESC, gross_revenue DESC
            LIMIT 500
            """,
            conn,
        )
        market_df = pd.read_sql(
            """
            SELECT * FROM gold_market_ohlcv_5m
            ORDER BY window_end DESC, symbol ASC
            LIMIT 500
            """,
            conn,
        )
        dlq_df = pd.read_sql(
            """
            SELECT * FROM gold_dlq_summary_5m
            ORDER BY window_end DESC, error_count DESC
            LIMIT 200
            """,
            conn,
        )
    return click_df, market_df, dlq_df, "PostgreSQL (Live)"


def _load_from_local_demo(data_dir: Path) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, str]:
    demo_dir = data_dir / "local_demo"
    click_path = demo_dir / "gold_clickstream_5m.json"
    market_path = demo_dir / "gold_market_ohlcv_5m.json"
    dlq_path = demo_dir / "gold_dlq_summary_5m.json"

    def _read(path: Path) -> pd.DataFrame:
        if not path.exists():
            return pd.DataFrame()
        return pd.DataFrame(json.loads(path.read_text(encoding="utf-8")))

    return _read(click_path), _read(market_path), _read(dlq_path), "Local Demo JSON"


def _load_from_sqlite(db_path: Path) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, str]:
    from warehouse.sqlite_store import SQLiteWarehouse

    store = SQLiteWarehouse(db_path)
    click_df = pd.DataFrame(
        store.query_table("gold_clickstream_5m", "window_end DESC, gross_revenue DESC", limit=500)
    )
    market_df = pd.DataFrame(
        store.query_table("gold_market_ohlcv_5m", "window_end DESC, symbol ASC", limit=500)
    )
    dlq_df = pd.DataFrame(
        store.query_table("gold_dlq_summary_5m", "window_end DESC, error_count DESC", limit=200)
    )
    return click_df, market_df, dlq_df, f"SQLite ({db_path.name})"


def load_data() -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame, str]:
    settings = load_settings()
    if settings.warehouse_backend == "postgres":
        try:
            return _load_from_postgres(settings.postgres_dsn)
        except Exception:
            pass
    if settings.sqlite_db_path.exists():
        return _load_from_sqlite(settings.sqlite_db_path)
    return _load_from_local_demo(settings.data_dir)


def main() -> None:
    st.title("⚡ PulseStream — Real-Time Clickstream & Market Data")
    st.caption("Bronze → Silver (Watermark + Dedup + DLQ) → Gold (5-Minute Tumbling Windows)")

    with st.sidebar:
        st.header("Controls")
        auto_refresh = st.toggle("Auto-refresh", value=False)
        refresh_sec = int(os.getenv("DASHBOARD_REFRESH_SECONDS", "5"))
        refresh_interval = st.slider("Refresh interval (s)", 2, 30, refresh_sec)
        if st.button("Refresh now"):
            st.rerun()

    click_df, market_df, dlq_df, source_label = load_data()
    st.sidebar.info(f"Data source: **{source_label}**")

    if click_df.empty and market_df.empty and dlq_df.empty:
        st.warning(
            "No Gold-layer metrics found yet. Start the local pipeline with "
            "`python -m scripts.run_pipeline --batches 5` (no Docker needed) "
            "or `python -m scripts.run_local_demo` to generate sample data."
        )
        return

    # KPI Row
    total_events = int(click_df["total_events"].sum()) if not click_df.empty else 0
    total_revenue = float(click_df["gross_revenue"].sum()) if not click_df.empty else 0.0
    total_trades = int(market_df["trade_count"].sum()) if not market_df.empty else 0
    total_dlq = int(dlq_df["error_count"].sum()) if not dlq_df.empty else 0
    avg_latency = (
        float(click_df["avg_latency_ms"].mean())
        if not click_df.empty and "avg_latency_ms" in click_df.columns
        else 0.0
    )

    k1, k2, k3, k4, k5 = st.columns(5)
    k1.metric("Clickstream Events", f"{total_events:,}")
    k2.metric("Gross Revenue", f"${total_revenue:,.2f}")
    k3.metric("Market Ticks", f"{total_trades:,}")
    k4.metric("DLQ Quarantined", f"{total_dlq:,}")
    k5.metric("Avg Latency", f"{avg_latency:,.0f} ms")

    tab_click, tab_market, tab_dlq = st.tabs(["Clickstream (5m)", "Market OHLCV (5m)", "DLQ Monitor"])

    with tab_click:
        if click_df.empty:
            st.info("No clickstream aggregates yet.")
        else:
            col_a, col_b = st.columns(2)
            with col_a:
                by_product = (
                    click_df.groupby("product_id", as_index=False)[["gross_revenue", "total_events", "purchase_count"]]
                    .sum()
                    .sort_values("gross_revenue", ascending=False)
                )
                fig_rev = px.bar(
                    by_product,
                    x="product_id",
                    y="gross_revenue",
                    color="product_id",
                    title="Gross Revenue by Product (5m Windows)",
                )
                st.plotly_chart(fig_rev, use_container_width=True)
            with col_b:
                by_cat = (
                    click_df.groupby("category", as_index=False)[["view_count", "add_to_cart_count", "purchase_count"]]
                    .sum()
                )
                fig_funnel = px.bar(
                    by_cat.melt(id_vars="category", var_name="stage", value_name="count"),
                    x="category",
                    y="count",
                    color="stage",
                    barmode="group",
                    title="Conversion Funnel by Category",
                )
                st.plotly_chart(fig_funnel, use_container_width=True)

            st.dataframe(click_df.head(50), use_container_width=True)

    with tab_market:
        if market_df.empty:
            st.info("No market OHLCV aggregates yet.")
        else:
            symbols = sorted(market_df["symbol"].unique())
            selected = st.selectbox("Symbol", symbols)
            sym_df = market_df[market_df["symbol"] == selected].sort_values("window_start")

            fig_candle = go.Figure(
                data=[
                    go.Candlestick(
                        x=sym_df["window_start"],
                        open=sym_df["open_price"],
                        high=sym_df["high_price"],
                        low=sym_df["low_price"],
                        close=sym_df["close_price"],
                        name=selected,
                    )
                ]
            )
            fig_candle.update_layout(title=f"{selected} — 5-Minute OHLCV Candles", xaxis_rangeslider_visible=False)
            st.plotly_chart(fig_candle, use_container_width=True)
            st.dataframe(sym_df.tail(50), use_container_width=True)

    with tab_dlq:
        if dlq_df.empty:
            st.success("Zero quarantined records in the Dead-Letter Queue.")
        else:
            by_reason = (
                dlq_df.groupby(["stream_name", "error_reason"], as_index=False)["error_count"]
                .sum()
                .sort_values("error_count", ascending=False)
            )
            fig_dlq = px.bar(
                by_reason,
                x="error_reason",
                y="error_count",
                color="stream_name",
                title="Quarantined Records by Error Reason",
            )
            st.plotly_chart(fig_dlq, use_container_width=True)
            st.dataframe(dlq_df.head(50), use_container_width=True)

    if auto_refresh:
        time.sleep(refresh_interval)
        st.rerun()


if __name__ == "__main__":
    main()
