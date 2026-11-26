"""Review list: records above their comparable-group threshold. Owner: D"""

import streamlit as st

from data_access import load_review_list

st.title("Review List")
year = st.number_input("Year", min_value=2012, max_value=2024, value=2024)
month = st.number_input("Month", min_value=1, max_value=12, value=11)
mode = st.text_input("Transport mode code (optional)") or None
try:
    st.dataframe(load_review_list(int(year), int(month), mode))
except NotImplementedError as error:
    st.info(f"Not built yet: {error}")
