"""Annual freight burden and pooled group comparisons."""

import duckdb
import streamlit as st

from data_access import GROUP_LEVELS, data_source, load_annual_trend, load_group_burden

st.set_page_config(page_title="Cost Overview", layout="wide")
st.title("Cost Overview")
source = data_source()
try:
    trend = load_annual_trend(source)
    st.subheader("Annual freight as a share of FOB value")
    annual_percent = trend.set_index(trend.fech_year.astype(str))["overall_burden"].mul(100)
    st.line_chart(annual_percent,
                  x_label="Declaration year", y_label="Freight / FOB (%)")
    level = st.selectbox("Group by", GROUP_LEVELS)
    groups = load_group_burden(level, source)
    st.dataframe(groups[[level, "records", "overall_burden", "freight_per_kg", "fob_share", "is_sparse"]],
                 hide_index=True, column_config={
                     "records": st.column_config.NumberColumn("Declarations", format="localized"),
                     "overall_burden": st.column_config.NumberColumn("Freight / FOB", format="percent"),
                     "freight_per_kg": st.column_config.NumberColumn("USD / net kg", format="%.2f"),
                     "fob_share": st.column_config.NumberColumn("FOB share", format="percent"),
                     "is_sparse": "Sparse group",
                 })
except (duckdb.Error, ValueError, OSError) as error:
    st.error(f"Could not load benchmarks ({type(error).__name__}). Check the data source or select the repository snapshot.")
