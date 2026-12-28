"""Run: python -m streamlit run member4_dashboard.py"""
from datetime import date
from pathlib import Path
import pandas as pd
import plotly.express as px
import streamlit as st
from src.analytics.interactive_dashboard_data import discover_runs, load_run, filtered_sales, sales_totals, quality_metrics

st.set_page_config(page_title="MetroMart | Cloud Analytics", page_icon="📊", layout="wide")
st.title("MetroMart | Cloud Analytics")
st.caption("Local AWS simulation · DuckDB query results · No live AWS connection")
root=Path(__file__).resolve().parent/"data_lake"/"analytics"/"athena-results"
runs=discover_runs(root)
if not runs:
    st.error("No complete local analytics run found. Execute python scripts/run_members_1_to_4.py first.")
    st.stop()
run=st.sidebar.selectbox("Analytics run",runs,format_func=lambda p:p.name)
try:
    summary,tables=load_run(run)
except (OSError,ValueError,KeyError,ArithmeticError) as e:
    st.error(f"Cannot load selected run: {e}")
    st.stop()

def df(key, rows=None):
    from decimal import Decimal
    records=tables[key] if rows is None else rows
    return pd.DataFrame([{k:float(v) if isinstance(v,Decimal) else v for k,v in r.items()} for r in records])

def money(amount):
    return f"₹{amount:,.2f}"

def table(key, data=None):
    frame=df(key,data)
    st.dataframe(frame,hide_index=True,width='stretch')
    st.download_button("Download displayed CSV",frame.to_csv(index=False),f"{key}.csv","text/csv",key=f"download_{key}")

sales,products,payments,operations,efficiency=st.tabs(["Sales","Products","Payments","Operations","Query efficiency"])
with sales:
    base=tables["sales"]
    if not base:
        st.info("No sales records in this run.")
    else:
        days=sorted(date.fromisoformat(r["order_date"]) for r in base)
        a,b,c,d=st.columns(4)
        start=a.date_input("From",min(days),min_value=min(days),max_value=max(days))
        end=b.date_input("To",max(days),min_value=min(days),max_value=max(days))
        channels=sorted({r["channel"] for r in base})
        cities=sorted({r["city"] for r in base})
        selected_channels=c.multiselect("Channel",channels,default=channels)
        selected_cities=d.multiselect("City",cities,default=cities)
        if start>end:
            st.warning("Choose a valid date range.")
        else:
            rows=filtered_sales(base,start,end,selected_channels,selected_cities)
            t=sales_totals(rows)
            cols=st.columns(4)
            cols[0].metric("Order count (group sum)",f'{t["order_count"]:,.0f}')
            cols[1].metric("Net sales",money(t["net_sales"]))
            cols[2].metric("Gross sales",money(t["gross_sales"]))
            cols[3].metric("Discount",money(t["total_discount"]))
            if rows:
                frame=df("sales",rows)
                daily=frame.groupby(["order_date","channel"],as_index=False)["net_sales"].sum()
                st.plotly_chart(px.line(daily,x="order_date",y="net_sales",color="channel",markers=True,title="Daily net sales by channel"),width='stretch')
                city=frame.groupby("city",as_index=False)["net_sales"].sum().sort_values("net_sales",ascending=False)
                st.plotly_chart(px.bar(city,x="city",y="net_sales",title="Net sales by city"),width='stretch')
                table("sales",rows)
            else:
                st.info("No matching sales.")
with products:
    st.caption("Top 10 revenue-ranked products from query 02; quantity sorting applies only to that returned set.")
    frame=df("products")
    if not frame.empty:
        metric=st.selectbox("Sort existing top 10 by",["total_net_sales","total_quantity"])
        st.plotly_chart(px.bar(frame.sort_values(metric),x=metric,y="product_id",orientation="h"),width='stretch')
    table("products")
with payments:
    frame=df("payments")
    if not frame.empty:
        st.plotly_chart(px.bar(frame,x="reconciliation_status",y="record_count",color="reconciliation_status"),width='stretch')
        issues=frame.loc[frame.reconciliation_status!="MATCHED","record_count"].sum()
        st.metric("Non-matched reconciliation records",f"{issues:,.0f}")
    table("payments")
with operations:
    q=quality_metrics(tables["quality"])
    a,b,c=st.columns(3)
    a.metric("Input records (all sources)",f'{q["total_input_records"]:,.0f}')
    b.metric("Rejected rows",f'{q["total_rejected_records"]:,.0f}')
    c.metric("Late events",f'{q["total_late_events"]:,.0f}')
    threshold=st.number_input("Local rejection alert threshold (%)",min_value=0.0,max_value=100.0,value=1.0,step=0.1)
    rate=q["rejection_rate_pct"]
    if rate is not None:
        st.metric("Weighted rejection rate",f"{rate:.3f}%")
        (st.warning if rate>threshold else st.success)(f"Simulated rejection alarm: {'ALARM' if rate>threshold else 'OK'}")
    st.caption("Interactive local alarm based on query 06; not a deployed CloudWatch alarm.")
    (st.success if q["reconciled"] else st.warning)("Source count reconciliation: "+("PASS" if q["reconciled"] else "CHECK"))
    st.subheader("Source quality and freshness"); table("quality")
    st.subheader("Delivery ageing"); table("delivery")
    st.subheader("Inventory movement"); table("inventory")
    st.subheader("Five-minute event windows"); table("stream")
with efficiency:
    cost=summary.get("cost_optimization",{})
    labels={"raw_orders_csv_bytes":"Raw CSV", "curated_orders_parquet_bytes":"Curated Parquet", "single_day_partition_parquet_bytes":"One-day partition"}
    items=[{"layout":label,"bytes":cost[key]} for key,label in labels.items() if key in cost]
    if items:
        st.plotly_chart(px.bar(pd.DataFrame(items),x="layout",y="bytes",text_auto=True,title="File-size scan proxies"),width='stretch')
    for key,label in [("compression_scan_reduction_pct","CSV to Parquet reduction"),("partition_pruned_scan_reduction_pct","Single-day partition reduction")]:
        if key in cost: st.metric(label,f"{cost[key]:.2f}%")
    st.caption("Local file-size estimates, not measured Athena billed bytes. Real cloud charges may differ; actual queries incur service-specific minimums and other costs.")
    if summary.get("kpis",{}).get("customer_plaintext_email_present") is False:
        st.success("Upstream output reports no plaintext customer email.")
    st.caption("All dashboard tables expose only explicitly allowed aggregate columns.")
