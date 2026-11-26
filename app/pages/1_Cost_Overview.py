"""Cost overview: annual trend and group burdens. Owner: D"""

import streamlit as st

from data_access import load_annual_trend, load_group_burden

st.title("Cost Overview")
try:
    st.line_chart(load_annual_trend(), x="fech_year", y="overall_burden")
    level = st.selectbox("Group by", ["hs2", "origin_country", "transport_mode", "entry_code"])
    st.dataframe(load_group_burden(level))
except NotImplementedError as error:
    st.info(f"Not built yet: {error}")
