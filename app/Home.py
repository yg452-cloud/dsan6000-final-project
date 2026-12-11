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
    "- **Model Evaluation**: C validation and holdout results\n\n"
    "Listed records are leads for review, not findings of fraud."
)

from botocore.exceptions import BotoCoreError, ClientError
from data_access import published_manifest

try:
    release = published_manifest()
    st.success(f"Published release: {release['release_id']}")
    st.caption(f"A input: {release['imports_uri']}")
    if release["c_results"]["retrained"]:
        st.info("B and C were computed from your cleaned dataset. Trained models, thresholds and individual review records are saved in your bucket.")
    elif release["c_results"]["individual_review_records_available"]:
        st.info("Updated monthly data and benchmarks are published. Review records use the previously trained models and thresholds; model evaluation is from the last training run.")
    else:
        st.info("B is calculated from your cleaned dataset. C evaluation and review summaries are reused reference results without retraining.")
    st.markdown("**Airflow flow:** Check A data → Build B → Train C → Evaluate → Calibrate → Score → Publish → Verify")
except (BotoCoreError, ClientError, OSError, ValueError):
    st.info("No dashboard release is available yet. Run the colombia_impo_dashboard_pipeline DAG, or select Repository snapshot on the analysis pages.")
