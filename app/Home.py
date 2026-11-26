"""Streamlit entry page. Run: streamlit run app/Home.py

Owner: D
"""

import streamlit as st

st.set_page_config(page_title="Colombia Import Freight", layout="wide")
st.title("Colombia Import Freight Costs")
st.markdown(
    "- **Cost Overview**: freight burden over time and by group\n"
    "- **Comparable Groups**: historical benchmark and support for one group\n"
    "- **Review List**: records whose freight deviates from comparable history\n\n"
    "Listed records are leads for review, not findings of fraud."
)
