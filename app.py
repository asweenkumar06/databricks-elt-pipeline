import streamlit as st
import pandas as pd
import numpy as np
import plotly.express as px
import plotly.graph_objects as go
import time, sys, os

st.set_page_config(
    page_title="ELT Pipeline Explorer",
    page_icon="🔁",
    layout="wide",
    initial_sidebar_state="expanded",
)

# ─── CSS ──────────────────────────────────────────────────────────────────────
st.markdown("""
<style>
@import url('https://fonts.googleapis.com/css2?family=IBM+Plex+Mono:wght@400;500;600&family=IBM+Plex+Sans:wght@300;400;500;600;700&display=swap');

html, body, [class*="css"] { font-family: 'IBM Plex Sans', sans-serif; }

[data-testid="stSidebar"] {
    background: #0d1117 !important;
    border-right: 1px solid #21262d;
}
[data-testid="stSidebar"] * { color: #c9d1d9 !important; }
[data-testid="stSidebar"] .stRadio label { font-size: 13px; padding: 6px 0; }

.main .block-container { background: #f6f8fa; padding-top: 1.5rem; max-width: 1400px; }
.stApp { background: #f6f8fa; }

.kpi-card {
    background: #fff; border: 1px solid #d0d7de; border-radius: 8px;
    padding: 18px 20px; text-align: center; box-shadow: 0 1px 3px rgba(0,0,0,.06);
    margin-bottom: 8px;
}
.kpi-val { font-family:'IBM Plex Mono',monospace; font-size:28px; font-weight:600; line-height:1; margin-bottom:4px; }
.kpi-lbl { font-size:11px; color:#57606a; text-transform:uppercase; letter-spacing:.06em; }

.sec { font-family:'IBM Plex Mono',monospace; font-size:11px; font-weight:500; color:#57606a;
       text-transform:uppercase; letter-spacing:.1em; margin:22px 0 10px;
       padding-bottom:6px; border-bottom:1px solid #d0d7de; }

.page-title { font-size:22px; font-weight:700; color:#24292f; margin-bottom:2px; }
.page-sub   { font-size:13px; color:#57606a; margin-bottom:18px; }

.layer-badge-bronze { background:#fb8f0020; color:#9a6700; border:1px solid #e3b34166;
    border-radius:4px; padding:3px 12px; font-size:12px; font-weight:600; font-family:'IBM Plex Mono',monospace; }
.layer-badge-silver { background:#0969da15; color:#0969da; border:1px solid #0969da44;
    border-radius:4px; padding:3px 12px; font-size:12px; font-weight:600; font-family:'IBM Plex Mono',monospace; }
.layer-badge-gold   { background:#bf860020; color:#7d4e00; border:1px solid #bf860044;
    border-radius:4px; padding:3px 12px; font-size:12px; font-weight:600; font-family:'IBM Plex Mono',monospace; }

.dq-critical { background:#ffebe9; border:1px solid #ff818266; border-radius:4px;
    padding:6px 12px; font-size:12px; color:#82071e; margin:3px 0; }
.dq-warning  { background:#fff8c5; border:1px solid #d4a72c66; border-radius:4px;
    padding:6px 12px; font-size:12px; color:#7d4e00; margin:3px 0; }
.dq-pass     { background:#dafbe1; border:1px solid #56d36444; border-radius:4px;
    padding:6px 12px; font-size:12px; color:#116329; margin:3px 0; }

.spark-code { background:#0d1117; border-radius:8px; padding:14px 18px; font-family:'IBM Plex Mono',monospace;
    font-size:12px; color:#c9d1d9; border:1px solid #21262d; margin:8px 0 14px; white-space:pre; overflow-x:auto; }
.spark-kw  { color:#ff7b72; }
.spark-fn  { color:#79c0ff; }
.spark-str { color:#a5d6ff; }
.spark-cm  { color:#8b949e; }
</style>
""", unsafe_allow_html=True)


# ─── Load pipeline (cached) ────────────────────────────────────────────────
@st.cache_data(show_spinner="Running ELT pipeline…")
def load_pipeline():
    sys.path.insert(0, os.path.dirname(__file__))
    from pipeline import run_full_pipeline
    return run_full_pipeline()

data = load_pipeline()
bronze = data["bronze"]
dq     = data["dq"]
silver = data["silver"]
gold   = data["gold"]


# ─── Sidebar ───────────────────────────────────────────────────────────────
with st.sidebar:
    st.markdown("## 🔁 ELT Explorer")
    st.markdown("Databricks ELT Pipeline\nVisualized & Interactive")
    st.markdown("---")
    st.markdown("**Navigation**")
    page = st.radio("", [
        "🏠  Overview & Architecture",
        "🥉  Bronze Layer",
        "🥈  Silver Layer",
        "🥇  Gold Layer — KPIs",
        "📈  Pipeline Monitor",
    ], label_visibility="collapsed")
    st.markdown("---")
    st.markdown("""
<div style='font-size:12px;line-height:2;color:#8b949e;'>
🥉 Bronze: <b style='color:#e3b341;'>{b}</b> orders<br>
🥈 Silver: <b style='color:#79c0ff;'>{s}</b> orders<br>
🥇 Gold Revenue: <b style='color:#ffa657;'>₹{r:,.0f}</b><br>
⚠️ DQ Issues: <b style='color:#ff7b72;'>{dq}</b>
</div>
""".format(
        b=bronze["meta"]["orders"]["rows"],
        s=silver["meta"]["orders"]["clean_rows"],
        r=gold["meta"]["total_revenue"],
        dq=dq["total_issues"],
    ), unsafe_allow_html=True)
    st.markdown("---")
    st.markdown("""
<div style='font-size:10px;color:#484f58;line-height:1.8;'>
Stack: Python · Pandas · Plotly<br>
Mirrors: PySpark · Spark SQL<br>
Architecture: Medallion (B/S/G)<br>
Data: Synthetic e-commerce
</div>""", unsafe_allow_html=True)


# ═══════════════════════════════════════════════════════════════════
# PAGE 1 — OVERVIEW & ARCHITECTURE
# ═══════════════════════════════════════════════════════════════════
if page == "🏠  Overview & Architecture":
    st.markdown('<div class="page-title">ELT Pipeline Explorer</div>', unsafe_allow_html=True)
    st.markdown('<div class="page-sub">Interactive visualization of a Databricks Medallion Architecture ELT pipeline — Bronze → Silver → Gold</div>', unsafe_allow_html=True)

    c1, c2, c3, c4, c5 = st.columns(5)
    with c1:
        st.markdown(f'<div class="kpi-card"><div class="kpi-val" style="color:#e3b341">{bronze["meta"]["orders"]["rows"]}</div><div class="kpi-lbl">Raw Orders</div></div>', unsafe_allow_html=True)
    with c2:
        st.markdown(f'<div class="kpi-card"><div class="kpi-val" style="color:#ff7b72">{dq["total_issues"]}</div><div class="kpi-lbl">DQ Issues Found</div></div>', unsafe_allow_html=True)
    with c3:
        st.markdown(f'<div class="kpi-card"><div class="kpi-val" style="color:#79c0ff">{silver["meta"]["orders"]["clean_rows"]}</div><div class="kpi-lbl">Clean Orders</div></div>', unsafe_allow_html=True)
    with c4:
        st.markdown(f'<div class="kpi-card"><div class="kpi-val" style="color:#ffa657">₹{gold["meta"]["total_revenue"]/100000:.1f}L</div><div class="kpi-lbl">Total Revenue</div></div>', unsafe_allow_html=True)
    with c5:
        st.markdown(f'<div class="kpi-card"><div class="kpi-val" style="color:#56d364">₹{gold["meta"]["total_profit"]/100000:.1f}L</div><div class="kpi-lbl">Gross Profit</div></div>', unsafe_allow_html=True)

    # Architecture diagram
    st.markdown('<div class="sec">Medallion Architecture</div>', unsafe_allow_html=True)

    fig = go.Figure()
    layers = [
        dict(x=0.12, label="SOURCE\nSYSTEM", color="#21262d", text_color="#8b949e", sub="CSV / API / DB"),
        dict(x=0.30, label="🥉 BRONZE", color="#7d4e00", text_color="#ffa657", sub="Raw · Append-only\nAuto Loader · COPY INTO"),
        dict(x=0.50, label="🥈 SILVER", color="#0a3069", text_color="#79c0ff", sub="Cleaned · Typed\nDedup · Null handling"),
        dict(x=0.70, label="🥇 GOLD", color="#5a3e1b", text_color="#e3b341", sub="Aggregated · KPIs\nSpark SQL · GROUP BY"),
        dict(x=0.88, label="BI / APP", color="#1a2f1a", text_color="#56d364", sub="Dashboard · Reports\nStreamlit · Power BI"),
    ]
    for l in layers:
        fig.add_shape(type="rect", x0=l["x"]-0.09, x1=l["x"]+0.09, y0=0.2, y1=0.8,
                      fillcolor=l["color"], line=dict(color="#30363d", width=1), layer="below")
        fig.add_annotation(x=l["x"], y=0.62, text=f"<b>{l['label']}</b>",
                           font=dict(color=l["text_color"], size=13, family="IBM Plex Mono"),
                           showarrow=False)
        fig.add_annotation(x=l["x"], y=0.38, text=l["sub"],
                           font=dict(color="#8b949e", size=10, family="IBM Plex Sans"),
                           showarrow=False, align="center")

    for i in range(len(layers)-1):
        x0 = layers[i]["x"] + 0.09
        x1 = layers[i+1]["x"] - 0.09
        fig.add_annotation(x=(x0+x1)/2, y=0.5, text="→",
                           font=dict(color="#58a6ff", size=20), showarrow=False)

    fig.update_layout(height=200, margin=dict(l=0,r=0,t=10,b=10),
                      plot_bgcolor="#0d1117", paper_bgcolor="#0d1117",
                      xaxis=dict(visible=False, range=[0,1]),
                      yaxis=dict(visible=False, range=[0,1]))
    st.plotly_chart(fig, use_container_width=True)

    # Pipeline steps
    st.markdown('<div class="sec">What This Pipeline Does</div>', unsafe_allow_html=True)
    col1, col2, col3 = st.columns(3)
    with col1:
        st.markdown("""
<div style="background:#fff;border:1px solid #d0d7de;border-radius:8px;padding:16px;">
  <div style="font-size:13px;font-weight:600;color:#e3b341;margin-bottom:8px;">🥉 Bronze — Ingestion</div>
  <div style="font-size:12px;color:#57606a;line-height:1.9;">
    ✦ Load raw CSV files as-is<br>
    ✦ No transformations applied<br>
    ✦ Append-only Delta table<br>
    ✦ Preserve original data forever<br>
    ✦ Equivalent: Auto Loader / COPY INTO
  </div>
</div>""", unsafe_allow_html=True)
    with col2:
        st.markdown("""
<div style="background:#fff;border:1px solid #d0d7de;border-radius:8px;padding:16px;">
  <div style="font-size:13px;font-weight:600;color:#79c0ff;margin-bottom:8px;">🥈 Silver — Cleansing</div>
  <div style="font-size:12px;color:#57606a;line-height:1.9;">
    ✦ Remove duplicates<br>
    ✦ Fix null values<br>
    ✦ Drop bad records<br>
    ✦ Cast & enrich columns<br>
    ✦ Equivalent: PySpark transforms
  </div>
</div>""", unsafe_allow_html=True)
    with col3:
        st.markdown("""
<div style="background:#fff;border:1px solid #d0d7de;border-radius:8px;padding:16px;">
  <div style="font-size:13px;font-weight:600;color:#e3b341;margin-bottom:8px;">🥇 Gold — Aggregation</div>
  <div style="font-size:12px;color:#57606a;line-height:1.9;">
    ✦ Revenue by category<br>
    ✦ Monthly trend analysis<br>
    ✦ City-wise performance<br>
    ✦ Top customer rankings<br>
    ✦ Equivalent: Spark SQL GROUP BY
  </div>
</div>""", unsafe_allow_html=True)

    # Revenue by category quick chart
    st.markdown('<div class="sec">Gold Layer Preview — Revenue by Category</div>', unsafe_allow_html=True)
    fig2 = px.bar(gold["category"], x="category", y="total_revenue",
                  color="total_revenue", color_continuous_scale=["#1f6feb","#388bfd","#58a6ff"],
                  labels={"total_revenue":"Revenue (₹)","category":"Category"})
    fig2.update_layout(height=300, margin=dict(l=0,r=0,t=10,b=0),
                       plot_bgcolor="#f6f8fa", paper_bgcolor="#f6f8fa",
                       font=dict(family="IBM Plex Sans", size=12),
                       coloraxis_showscale=False,
                       xaxis=dict(gridcolor="#e8eaed"), yaxis=dict(gridcolor="#e8eaed"))
    st.plotly_chart(fig2, use_container_width=True)


# ═══════════════════════════════════════════════════════════════════
# PAGE 2 — BRONZE LAYER
# ═══════════════════════════════════════════════════════════════════
elif page == "🥉  Bronze Layer":
    st.markdown('<div class="page-title">🥉 Bronze Layer</div>', unsafe_allow_html=True)
    st.markdown('<div class="page-sub">Raw ingested data — no transformations, append-only, source of truth</div>', unsafe_allow_html=True)

    b1, b2, b3, b4 = st.columns(4)
    with b1:
        st.markdown(f'<div class="kpi-card"><div class="kpi-val" style="color:#e3b341">{bronze["meta"]["orders"]["rows"]}</div><div class="kpi-lbl">Raw Order Rows</div></div>', unsafe_allow_html=True)
    with b2:
        st.markdown(f'<div class="kpi-card"><div class="kpi-val" style="color:#e3b341">{bronze["meta"]["customers"]["rows"]}</div><div class="kpi-lbl">Customer Rows</div></div>', unsafe_allow_html=True)
    with b3:
        st.markdown(f'<div class="kpi-card"><div class="kpi-val" style="color:#e3b341">{bronze["meta"]["products"]["rows"]}</div><div class="kpi-lbl">Product Rows</div></div>', unsafe_allow_html=True)
    with b4:
        null_count = int(bronze["orders"].isna().sum().sum())
        st.markdown(f'<div class="kpi-card"><div class="kpi-val" style="color:#ff7b72">{null_count}</div><div class="kpi-lbl">Total Null Values</div></div>', unsafe_allow_html=True)

    # Spark SQL equivalent
    st.markdown('<div class="sec">Databricks Equivalent — Auto Loader</div>', unsafe_allow_html=True)
    st.markdown("""
<div class="spark-code"><span class="spark-cm">-- Databricks: Ingest raw CSV into Bronze Delta table</span>
<span class="spark-kw">CREATE</span> <span class="spark-kw">OR</span> <span class="spark-kw">REPLACE</span> <span class="spark-kw">TABLE</span> bronze_orders
<span class="spark-kw">USING</span> DELTA
<span class="spark-kw">AS</span>
<span class="spark-fn">SELECT</span> *, <span class="spark-fn">current_timestamp</span>() <span class="spark-kw">AS</span> ingested_at
<span class="spark-kw">FROM</span> <span class="spark-fn">read_files</span>(<span class="spark-str">'/mnt/raw/orders/*.csv'</span>,
  format => <span class="spark-str">'csv'</span>,
  header => <span class="spark-str">'true'</span>,
  inferSchema => <span class="spark-str">'true'</span>
)</div>
""", unsafe_allow_html=True)

    # DQ Issues found in Bronze
    st.markdown('<div class="sec">Data Quality Issues Detected</div>', unsafe_allow_html=True)
    for _, row in dq["report"].iterrows():
        if row["count"] == 0:
            cls = "dq-pass"
            icon = "✅"
        elif row["severity"] == "Critical":
            cls = "dq-critical"
            icon = "🔴"
        else:
            cls = "dq-warning"
            icon = "⚠️"
        st.markdown(f"""
<div class="{cls}">
  {icon} <b>{row['check']}</b>: {row['count']} rows affected
  &nbsp;→&nbsp; Action: {row['action']}
</div>""", unsafe_allow_html=True)

    # Raw data preview
    st.markdown('<div class="sec">Raw Orders Table (Bronze)</div>', unsafe_allow_html=True)
    table_filter = st.selectbox("Show rows", ["All", "With nulls only", "Duplicates only", "Negative prices"])
    df_show = bronze["orders"].copy()
    if table_filter == "With nulls only":
        df_show = df_show[df_show.isna().any(axis=1)]
    elif table_filter == "Duplicates only":
        df_show = df_show[df_show.duplicated(subset=["order_id"], keep=False)]
    elif table_filter == "Negative prices":
        df_show = df_show[df_show["unit_price"] < 0]

    st.dataframe(df_show.head(100), use_container_width=True, height=320)
    st.caption(f"Showing {min(100, len(df_show))} of {len(df_show)} rows")

    # Schema
    st.markdown('<div class="sec">Bronze Schema</div>', unsafe_allow_html=True)
    schema_df = pd.DataFrame({
        "Column": bronze["orders"].columns,
        "Dtype":  bronze["orders"].dtypes.astype(str).values,
        "Nulls":  bronze["orders"].isna().sum().values,
        "Sample": [str(bronze["orders"][c].dropna().iloc[0]) if bronze["orders"][c].notna().any() else "NULL"
                   for c in bronze["orders"].columns],
    })
    st.dataframe(schema_df, use_container_width=True, hide_index=True)


# ═══════════════════════════════════════════════════════════════════
# PAGE 3 — SILVER LAYER
# ═══════════════════════════════════════════════════════════════════
elif page == "🥈  Silver Layer":
    st.markdown('<div class="page-title">🥈 Silver Layer</div>', unsafe_allow_html=True)
    st.markdown('<div class="page-sub">Cleaned, typed, deduplicated and enriched data — ready for analytics</div>', unsafe_allow_html=True)

    sm = silver["meta"]
    s1, s2, s3, s4 = st.columns(4)
    with s1:
        st.markdown(f'<div class="kpi-card"><div class="kpi-val" style="color:#79c0ff">{sm["orders"]["clean_rows"]}</div><div class="kpi-lbl">Clean Orders</div></div>', unsafe_allow_html=True)
    with s2:
        st.markdown(f'<div class="kpi-card"><div class="kpi-val" style="color:#ff7b72">{sm["orders"]["dropped"]}</div><div class="kpi-lbl">Rows Dropped</div></div>', unsafe_allow_html=True)
    with s3:
        pct = round(sm["orders"]["clean_rows"] / sm["orders"]["raw_rows"] * 100, 1)
        st.markdown(f'<div class="kpi-card"><div class="kpi-val" style="color:#56d364">{pct}%</div><div class="kpi-lbl">Data Retained</div></div>', unsafe_allow_html=True)
    with s4:
        st.markdown(f'<div class="kpi-card"><div class="kpi-val" style="color:#79c0ff">{sm["elapsed_sec"]}s</div><div class="kpi-lbl">Transform Time</div></div>', unsafe_allow_html=True)

    # PySpark code
    st.markdown('<div class="sec">Databricks Equivalent — PySpark Transforms</div>', unsafe_allow_html=True)
    st.markdown("""
<div class="spark-code"><span class="spark-cm"># PySpark: Bronze → Silver transformation</span>
<span class="spark-kw">from</span> pyspark.sql.functions <span class="spark-kw">import</span> col, to_timestamp, when, current_timestamp

silver_orders = (spark
  .<span class="spark-fn">read</span>.<span class="spark-fn">format</span>(<span class="spark-str">"delta"</span>).<span class="spark-fn">load</span>(<span class="spark-str">"/delta/bronze_orders"</span>)
  .<span class="spark-fn">dropDuplicates</span>([<span class="spark-str">"order_id"</span>])
  .<span class="spark-fn">filter</span>(<span class="spark-fn">col</span>(<span class="spark-str">"unit_price"</span>) > 0)
  .<span class="spark-fn">withColumn</span>(<span class="spark-str">"order_date"</span>, <span class="spark-fn">to_timestamp</span>(<span class="spark-str">"order_date"</span>))
  .<span class="spark-fn">filter</span>(<span class="spark-fn">col</span>(<span class="spark-str">"order_date"</span>) <= <span class="spark-fn">current_timestamp</span>())
  .<span class="spark-fn">fillna</span>({<span class="spark-str">"email"</span>: <span class="spark-str">"unknown@email.com"</span>, <span class="spark-str">"phone"</span>: <span class="spark-str">"0000000000"</span>})
  .<span class="spark-fn">withColumn</span>(<span class="spark-str">"total_amount"</span>, <span class="spark-fn">col</span>(<span class="spark-str">"unit_price"</span>) * <span class="spark-fn">col</span>(<span class="spark-str">"quantity"</span>))
  .<span class="spark-fn">withColumn</span>(<span class="spark-str">"order_month"</span>, <span class="spark-fn">date_trunc</span>(<span class="spark-str">"month"</span>, <span class="spark-fn">col</span>(<span class="spark-str">"order_date"</span>)))
)
silver_orders.<span class="spark-fn">write</span>.<span class="spark-fn">format</span>(<span class="spark-str">"delta"</span>).<span class="spark-fn">mode</span>(<span class="spark-str">"overwrite"</span>).<span class="spark-fn">save</span>(<span class="spark-str">"/delta/silver_orders"</span>)</div>
""", unsafe_allow_html=True)

    # Before vs after comparison
    st.markdown('<div class="sec">Before vs After — Data Quality</div>', unsafe_allow_html=True)
    comp_data = {
        "Metric": ["Total Rows", "Null Emails", "Null Phones", "Negative Prices", "Duplicates", "Future Dates"],
        "Bronze (Raw)": [
            sm["orders"]["raw_rows"],
            int(bronze["orders"]["email"].isna().sum()),
            int(bronze["orders"]["phone"].isna().sum()),
            int((bronze["orders"]["unit_price"] < 0).sum()),
            int(bronze["orders"].duplicated(subset=["order_id"]).sum()),
            int((pd.to_datetime(bronze["orders"]["order_date"], errors="coerce") > pd.Timestamp.now()).sum()),
        ],
        "Silver (Clean)": [
            sm["orders"]["clean_rows"],
            int(silver["orders"]["email"].isna().sum()),
            int(silver["orders"]["phone"].isna().sum()),
            0, 0, 0,
        ],
    }
    comp_df = pd.DataFrame(comp_data)
    st.dataframe(comp_df, use_container_width=True, hide_index=True)

    # Silver table preview
    st.markdown('<div class="sec">Silver Orders Table</div>', unsafe_allow_html=True)
    cat_filter = st.multiselect("Filter by category", sorted(silver["orders"]["category"].unique()), default=[])
    sdf = silver["orders"].copy()
    if cat_filter:
        sdf = sdf[sdf["category"].isin(cat_filter)]

    display_cols = ["order_id","customer_id","product_name","category","unit_price",
                    "quantity","total_amount","gross_profit","order_status","city","order_month","is_high_value"]
    st.dataframe(sdf[display_cols].head(100), use_container_width=True, height=320)

    # Distribution charts
    st.markdown('<div class="sec">Silver Data Distributions</div>', unsafe_allow_html=True)
    ch1, ch2 = st.columns(2)
    with ch1:
        fig = px.histogram(silver["orders"], x="total_amount", nbins=40,
                           title="Order Amount Distribution",
                           color_discrete_sequence=["#79c0ff"])
        fig.update_layout(height=260, margin=dict(l=0,r=0,t=30,b=0),
                          plot_bgcolor="#f6f8fa", paper_bgcolor="#f6f8fa",
                          font=dict(family="IBM Plex Sans",size=12))
        st.plotly_chart(fig, use_container_width=True)
    with ch2:
        status_counts = silver["orders"]["order_status"].value_counts().reset_index()
        status_counts.columns = ["status","count"]
        fig2 = px.pie(status_counts, values="count", names="status",
                      title="Order Status Split",
                      color_discrete_sequence=px.colors.qualitative.Set2)
        fig2.update_layout(height=260, margin=dict(l=0,r=0,t=30,b=0),
                           paper_bgcolor="#f6f8fa", font=dict(family="IBM Plex Sans",size=12))
        st.plotly_chart(fig2, use_container_width=True)


# ═══════════════════════════════════════════════════════════════════
# PAGE 4 — GOLD LAYER KPIs
# ═══════════════════════════════════════════════════════════════════
elif page == "🥇  Gold Layer — KPIs":
    st.markdown('<div class="page-title">🥇 Gold Layer — Business KPIs</div>', unsafe_allow_html=True)
    st.markdown('<div class="page-sub">Aggregated analytics — the final output of the ELT pipeline served to dashboards</div>', unsafe_allow_html=True)

    gm = gold["meta"]
    g1, g2, g3, g4 = st.columns(4)
    with g1:
        st.markdown(f'<div class="kpi-card"><div class="kpi-val" style="color:#e3b341">₹{gm["total_revenue"]/100000:.1f}L</div><div class="kpi-lbl">Total Revenue</div></div>', unsafe_allow_html=True)
    with g2:
        st.markdown(f'<div class="kpi-card"><div class="kpi-val" style="color:#56d364">₹{gm["total_profit"]/100000:.1f}L</div><div class="kpi-lbl">Gross Profit</div></div>', unsafe_allow_html=True)
    with g3:
        st.markdown(f'<div class="kpi-card"><div class="kpi-val" style="color:#79c0ff">{gm["total_orders"]:,}</div><div class="kpi-lbl">Total Orders</div></div>', unsafe_allow_html=True)
    with g4:
        aov = round(gm["total_revenue"] / gm["total_orders"], 2)
        st.markdown(f'<div class="kpi-card"><div class="kpi-val" style="color:#ffa657">₹{aov:,.0f}</div><div class="kpi-lbl">Avg Order Value</div></div>', unsafe_allow_html=True)

    # Spark SQL
    st.markdown('<div class="sec">Databricks Equivalent — Spark SQL</div>', unsafe_allow_html=True)
    st.markdown("""
<div class="spark-code"><span class="spark-cm">-- Gold: Revenue by category (Spark SQL)</span>
<span class="spark-fn">SELECT</span>
    category,
    <span class="spark-fn">SUM</span>(total_amount)                          <span class="spark-kw">AS</span> total_revenue,
    <span class="spark-fn">COUNT</span>(order_id)                             <span class="spark-kw">AS</span> total_orders,
    <span class="spark-fn">ROUND</span>(<span class="spark-fn">AVG</span>(total_amount), 2)                  <span class="spark-kw">AS</span> avg_order_value,
    <span class="spark-fn">SUM</span>(gross_profit)                          <span class="spark-kw">AS</span> total_profit,
    <span class="spark-fn">ROUND</span>(<span class="spark-fn">SUM</span>(total_amount) * 100.0
          / <span class="spark-fn">SUM</span>(<span class="spark-fn">SUM</span>(total_amount)) <span class="spark-kw">OVER</span>(), 1) <span class="spark-kw">AS</span> revenue_share_pct
<span class="spark-kw">FROM</span> silver_orders
<span class="spark-kw">GROUP BY</span> category
<span class="spark-kw">ORDER BY</span> total_revenue <span class="spark-kw">DESC</span></div>
""", unsafe_allow_html=True)

    # Charts row 1
    st.markdown('<div class="sec">Revenue Analysis</div>', unsafe_allow_html=True)
    ch1, ch2 = st.columns(2)
    with ch1:
        fig = px.bar(gold["category"], x="category", y="total_revenue",
                     color="revenue_share_pct", color_continuous_scale="YlOrRd",
                     title="Revenue by Category",
                     labels={"total_revenue":"Revenue (₹)","category":""})
        fig.update_layout(height=300,margin=dict(l=0,r=0,t=30,b=0),
                          plot_bgcolor="#f6f8fa",paper_bgcolor="#f6f8fa",
                          font=dict(family="IBM Plex Sans",size=12),coloraxis_showscale=False)
        st.plotly_chart(fig, use_container_width=True)
    with ch2:
        fig2 = px.line(gold["monthly"], x="order_month", y="revenue",
                       title="Monthly Revenue Trend",
                       markers=True, color_discrete_sequence=["#58a6ff"])
        fig2.add_scatter(x=gold["monthly"]["order_month"], y=gold["monthly"]["profit"],
                         name="Profit", line=dict(color="#56d364", dash="dot"))
        fig2.update_layout(height=300,margin=dict(l=0,r=0,t=30,b=0),
                           plot_bgcolor="#f6f8fa",paper_bgcolor="#f6f8fa",
                           font=dict(family="IBM Plex Sans",size=12),
                           xaxis=dict(gridcolor="#e8eaed"),yaxis=dict(gridcolor="#e8eaed"))
        st.plotly_chart(fig2, use_container_width=True)

    # Charts row 2
    ch3, ch4 = st.columns(2)
    with ch3:
        fig3 = px.bar(gold["city"], x="revenue", y="city", orientation="h",
                      title="Revenue by City",
                      color="revenue", color_continuous_scale="Blues",
                      labels={"revenue":"Revenue (₹)","city":""})
        fig3.update_layout(height=320,margin=dict(l=0,r=0,t=30,b=0),
                           plot_bgcolor="#f6f8fa",paper_bgcolor="#f6f8fa",
                           font=dict(family="IBM Plex Sans",size=12),coloraxis_showscale=False)
        st.plotly_chart(fig3, use_container_width=True)
    with ch4:
        fig4 = px.pie(gold["payment"], values="revenue", names="payment_method",
                      title="Revenue by Payment Method",
                      color_discrete_sequence=px.colors.qualitative.Pastel)
        fig4.update_layout(height=320,margin=dict(l=0,r=0,t=30,b=0),
                           paper_bgcolor="#f6f8fa",font=dict(family="IBM Plex Sans",size=12))
        st.plotly_chart(fig4, use_container_width=True)

    # Top customers
    st.markdown('<div class="sec">Top 10 Customers by Revenue</div>', unsafe_allow_html=True)
    tc = gold["top_customers"][["customer_name","city","loyalty_tier","total_spent","order_count","avg_order"]].copy()
    tc["total_spent"] = tc["total_spent"].apply(lambda x: f"₹{x:,.0f}")
    tc["avg_order"]   = tc["avg_order"].apply(lambda x: f"₹{x:,.0f}")
    tc.columns = ["Customer","City","Loyalty Tier","Total Spent","Orders","Avg Order"]
    st.dataframe(tc, use_container_width=True, hide_index=True)

    # Gold table
    st.markdown('<div class="sec">Gold Table — Category KPIs</div>', unsafe_allow_html=True)
    gcat = gold["category"].copy()
    gcat["total_revenue"]   = gcat["total_revenue"].apply(lambda x: f"₹{x:,.0f}")
    gcat["total_profit"]    = gcat["total_profit"].apply(lambda x: f"₹{x:,.0f}")
    gcat["avg_order_value"] = gcat["avg_order_value"].apply(lambda x: f"₹{x:,.0f}")
    gcat["revenue_share_pct"] = gcat["revenue_share_pct"].apply(lambda x: f"{x}%")
    gcat.columns = ["Category","Total Revenue","Total Orders","Avg Order Value","Total Profit","Total Units","Revenue Share"]
    st.dataframe(gcat, use_container_width=True, hide_index=True)


# ═══════════════════════════════════════════════════════════════════
# PAGE 5 — PIPELINE MONITOR
# ═══════════════════════════════════════════════════════════════════
elif page == "📈  Pipeline Monitor":
    st.markdown('<div class="page-title">📈 Pipeline Monitor</div>', unsafe_allow_html=True)
    st.markdown('<div class="page-sub">Row counts, data quality scores, and incremental load simulator</div>', unsafe_allow_html=True)

    # Layer funnel
    st.markdown('<div class="sec">Data Flow — Row Count Funnel</div>', unsafe_allow_html=True)
    bronze_rows = bronze["meta"]["orders"]["rows"]
    silver_rows = silver["meta"]["orders"]["clean_rows"]
    gold_rows   = len(gold["category"])

    funnel_fig = go.Figure(go.Funnel(
        y=["🥉 Bronze (Raw)", "🥈 Silver (Clean)", "🥇 Gold (Aggregated)"],
        x=[bronze_rows, silver_rows, gold_rows],
        textinfo="value+percent initial",
        marker=dict(color=["#e3b341","#79c0ff","#ffa657"]),
        connector=dict(line=dict(color="#30363d", width=2)),
    ))
    funnel_fig.update_layout(height=300, margin=dict(l=0,r=0,t=10,b=0),
                             plot_bgcolor="#f6f8fa", paper_bgcolor="#f6f8fa",
                             font=dict(family="IBM Plex Sans",size=13))
    st.plotly_chart(funnel_fig, use_container_width=True)

    # Layer comparison table
    st.markdown('<div class="sec">Layer-by-Layer Summary</div>', unsafe_allow_html=True)
    summary = pd.DataFrame([
        {"Layer":"🥉 Bronze","Table":"orders","Rows": bronze_rows,"Nulls": int(bronze["orders"].isna().sum().sum()),"Duplicates": int(bronze["orders"].duplicated(subset=["order_id"]).sum()),"Status":"✅ Loaded"},
        {"Layer":"🥉 Bronze","Table":"customers","Rows": bronze["meta"]["customers"]["rows"],"Nulls":0,"Duplicates":0,"Status":"✅ Loaded"},
        {"Layer":"🥉 Bronze","Table":"products","Rows": bronze["meta"]["products"]["rows"],"Nulls":0,"Duplicates":0,"Status":"✅ Loaded"},
        {"Layer":"🥈 Silver","Table":"orders","Rows": silver_rows,"Nulls":0,"Duplicates":0,"Status":"✅ Cleaned"},
        {"Layer":"🥈 Silver","Table":"customers","Rows": silver["meta"]["customers"]["clean_rows"],"Nulls":0,"Duplicates":0,"Status":"✅ Cleaned"},
        {"Layer":"🥈 Silver","Table":"products","Rows": silver["meta"]["products"]["clean_rows"],"Nulls":0,"Duplicates":0,"Status":"✅ Cleaned"},
        {"Layer":"🥇 Gold","Table":"category_kpis","Rows": len(gold["category"]),"Nulls":0,"Duplicates":0,"Status":"✅ Aggregated"},
        {"Layer":"🥇 Gold","Table":"monthly_trend","Rows": len(gold["monthly"]),"Nulls":0,"Duplicates":0,"Status":"✅ Aggregated"},
        {"Layer":"🥇 Gold","Table":"city_kpis","Rows": len(gold["city"]),"Nulls":0,"Duplicates":0,"Status":"✅ Aggregated"},
    ])
    st.dataframe(summary, use_container_width=True, hide_index=True)

    # DQ Score
    st.markdown('<div class="sec">Data Quality Score</div>', unsafe_allow_html=True)
    dq_score = round((silver_rows / bronze_rows) * 100, 1)
    col_dq1, col_dq2 = st.columns([1, 2])
    with col_dq1:
        color = "#56d364" if dq_score > 92 else ("#e3b341" if dq_score > 85 else "#ff7b72")
        st.markdown(f"""
<div class="kpi-card">
  <div class="kpi-val" style="color:{color};font-size:42px;">{dq_score}%</div>
  <div class="kpi-lbl">Data Quality Score</div>
  <div style="font-size:11px;color:#57606a;margin-top:6px;">
    {bronze_rows} raw → {silver_rows} clean rows
  </div>
</div>""", unsafe_allow_html=True)
    with col_dq2:
        for _, row in dq["report"].iterrows():
            if row["count"] == 0:
                cls, icon = "dq-pass", "✅"
            elif row["severity"] == "Critical":
                cls, icon = "dq-critical", "🔴"
            else:
                cls, icon = "dq-warning", "⚠️"
            st.markdown(f'<div class="{cls}">{icon} <b>{row["check"]}</b>: {row["count"]} rows — {row["action"]}</div>', unsafe_allow_html=True)

    # Incremental load simulator
    st.markdown('<div class="sec">Incremental Load Simulator</div>', unsafe_allow_html=True)
    st.markdown('<div style="font-size:13px;color:#57606a;margin-bottom:12px;">Simulate a new batch of orders arriving and see how the pipeline handles incremental processing — equivalent to Databricks Structured Streaming / Delta MERGE.</div>', unsafe_allow_html=True)

    new_orders = st.slider("New orders in batch", 10, 500, 100)
    dup_rate   = st.slider("Duplicate rate (%)", 0, 20, 5)
    null_rate  = st.slider("Null/bad record rate (%)", 0, 20, 8)

    if st.button("▶  Run Incremental Batch", type="primary"):
        with st.spinner("Processing batch…"):
            time.sleep(1.2)
            dupes    = int(new_orders * dup_rate / 100)
            bad      = int(new_orders * null_rate / 100)
            clean    = new_orders - dupes - bad
            progress = st.progress(0)
            for i in range(101):
                time.sleep(0.01)
                progress.progress(i)

        st.success(f"✅ Batch complete!")
        r1, r2, r3, r4 = st.columns(4)
        with r1:
            st.markdown(f'<div class="kpi-card"><div class="kpi-val" style="color:#e3b341">{new_orders}</div><div class="kpi-lbl">Rows Received</div></div>', unsafe_allow_html=True)
        with r2:
            st.markdown(f'<div class="kpi-card"><div class="kpi-val" style="color:#ff7b72">{dupes + bad}</div><div class="kpi-lbl">Rows Rejected</div></div>', unsafe_allow_html=True)
        with r3:
            st.markdown(f'<div class="kpi-card"><div class="kpi-val" style="color:#56d364">{clean}</div><div class="kpi-lbl">Rows Loaded to Silver</div></div>', unsafe_allow_html=True)
        with r4:
            st.markdown(f'<div class="kpi-card"><div class="kpi-val" style="color:#79c0ff">{round(clean/new_orders*100,1)}%</div><div class="kpi-lbl">Batch Quality Score</div></div>', unsafe_allow_html=True)

        st.markdown("""
<div class="spark-code"><span class="spark-cm">-- Databricks: MERGE incremental batch into Silver (Upsert)</span>
<span class="spark-fn">MERGE INTO</span> silver_orders <span class="spark-kw">AS</span> target
<span class="spark-kw">USING</span> bronze_orders_batch <span class="spark-kw">AS</span> source
<span class="spark-kw">ON</span> target.order_id = source.order_id
<span class="spark-kw">WHEN MATCHED THEN UPDATE SET</span> *
<span class="spark-kw">WHEN NOT MATCHED THEN INSERT</span> *</div>
""", unsafe_allow_html=True)
