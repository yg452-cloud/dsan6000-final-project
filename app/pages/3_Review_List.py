"""Declarations above the frozen comparable-group threshold."""

import duckdb
import streamlit as st

from colombia_impo.common.config import FIRST_YEAR, LAST_YEAR
from data_access import data_source, load_review_list, load_review_summary, published_manifest

st.set_page_config(page_title="Review List", layout="wide")
st.title("Review List")
source = data_source()
year_col, month_col, mode_col = st.columns(3)
year = year_col.number_input("Source year", min_value=FIRST_YEAR, max_value=LAST_YEAR, value=2024)
month = month_col.number_input("Source month", min_value=1, max_value=12, value=11)
try:
    individual = source == "s3" or (source == "published" and published_manifest()["c_results"]["individual_review_records_available"])
except (OSError, ValueError):
    st.info("Dashboard data is not available yet. Check the Airflow run, or select Repository snapshot.")
    st.stop()
if not individual:
    st.caption("Existing 2024 review totals, reused without retraining. These are monthly summaries; individual declarations require the scored review table.")
    summary = load_review_summary(year, month, source)
    if summary.empty:
        st.info("The repository has no published summary for this month.")
    else:
        st.metric("Listed declarations", f"{summary.listed.sum():,}")
        listed = summary[summary.listed > 0]
        if listed.empty:
            st.info("This month was scored, but no declaration exceeded its threshold.")
        else:
            st.dataframe(listed, hide_index=True, column_config={
                "level": "Comparison level", "listed": "Listed declarations",
                "freight_usd": st.column_config.NumberColumn("Total freight (USD)", format="%.2f"),
            })
else:
    mode = mode_col.text_input("Transport mode code (optional)").strip() or None
    st.caption("Excess is the log freight residual minus the comparable-group threshold. The largest excess appears first.")
    try:
        rows = load_review_list(year, month, mode)
        if rows.empty:
            st.info("No listed declarations match these filters.")
        else:
            st.dataframe(rows, hide_index=True, column_config={
                "freight_usd": st.column_config.NumberColumn("Actual freight (USD)", format="%.2f"),
                "predicted_freight_usd": st.column_config.NumberColumn("Predicted freight (USD)", format="%.2f"),
                "excess": st.column_config.NumberColumn("Excess over threshold", format="%.3f"),
                "level": "Comparison level", "group_records": "Group support",
            })
    except (duckdb.Error, ValueError, OSError) as error:
        st.error(f"Could not read the review table ({type(error).__name__}). Check S3 access and whether scoring has published it.")
