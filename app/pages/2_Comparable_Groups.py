"""Comparable group lookup: benchmark and support for one group. Owner: D"""

import streamlit as st

from data_access import load_group_burden

st.title("Comparable Groups")
try:
    level = st.selectbox("Level", ["hs2", "origin_country", "transport_mode", "entry_code"])
    groups = load_group_burden(level)
    key = st.selectbox("Group", groups[level].tolist())
    st.dataframe(groups[groups[level] == key])
except NotImplementedError as error:
    st.info(f"Not built yet: {error}")
