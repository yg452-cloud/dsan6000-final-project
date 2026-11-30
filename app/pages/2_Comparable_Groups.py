"""Historical freight benchmark and sample support for one group."""

import duckdb
import pandas as pd
import streamlit as st

from data_access import GROUP_LEVELS, data_source, load_group_burden

st.set_page_config(page_title="Comparable Groups", layout="wide")
st.title("Comparable Groups")
source = data_source()
level = st.selectbox("Level", GROUP_LEVELS)
try:
    groups = load_group_burden(level, source)
    if groups.empty:
        st.info("This level has no published groups.")
    else:
        key = st.selectbox("Group", groups[level].tolist(),
                           format_func=lambda value: "Missing code" if pd.isna(value) else str(value))
        matches = groups[level].isna() if pd.isna(key) else groups[level].eq(key)
        row = groups.loc[matches].iloc[0]
        support, burden, per_kg = st.columns(3)
        support.metric("Declarations", f"{row.records:,}")
        burden.metric("Freight / FOB", f"{row.overall_burden:.2%}")
        per_kg.metric("Freight per net kg", f"USD {row.freight_per_kg:,.2f}")
        if row.is_sparse:
            st.info("This group falls below the benchmark's minimum record count.")
        st.dataframe(groups.loc[matches, ["fob_usd", "freight_usd", "net_weight_kg",
                                          "median_record_burden", "fob_share"]], hide_index=True,
                     column_config={
                         "fob_usd": st.column_config.NumberColumn("FOB (USD)", format="localized"),
                         "freight_usd": st.column_config.NumberColumn("Freight (USD)", format="localized"),
                         "net_weight_kg": st.column_config.NumberColumn("Net kg", format="localized"),
                         "median_record_burden": st.column_config.NumberColumn("Median freight / FOB", format="percent"),
                         "fob_share": st.column_config.NumberColumn("FOB share", format="percent"),
                     })
except (duckdb.Error, ValueError, OSError) as error:
    st.error(f"Could not load group benchmarks ({type(error).__name__}). Check the data source or select the repository snapshot.")
