"""Streamlit entry page. Run: streamlit run app/Home.py

Owner: D
"""

import streamlit as st

st.set_page_config(page_title="Colombia Import Freight", layout="wide")
st.title("Colombia Import Freight Costs")
st.markdown(
    "- **Cost Overview**: freight burden over time and by group\n"
    "- **Comparable Groups**: historical benchmark and support for one group\n"
    "- **Review List**: records whose freight deviates from comparable history\n"
    "- **Model Evaluation**: baseline and logistics model errors on the validation and holdout years\n\n"
    "Listed records are leads for review, not findings of fraud."
)

from botocore.exceptions import BotoCoreError, ClientError
from data_access import published_manifest

try:
    release = published_manifest()
    st.success(f"Published release: {release['release_id']}")
    st.caption(f"Cleaned imports: {release['imports_uri']}")
    if release["c_results"]["retrained"]:
        st.info("Benchmarks and models were computed from the cleaned dataset. Trained models, thresholds and individual review records are saved in the output bucket.")
    elif release["c_results"]["individual_review_records_available"]:
        st.info("Updated monthly data and benchmarks are published. Review records use the previously trained models and thresholds; model evaluation is from the last training run.")
    else:
        st.info("Benchmarks are calculated from the cleaned dataset. Model evaluation and review summaries are reused reference results without retraining.")
    st.markdown("**Airflow flow:** Check cleaned data → Build benchmarks → Train models → Evaluate → Calibrate → Score → Publish → Verify")
except (BotoCoreError, ClientError, OSError, ValueError):
    st.info("No dashboard release is available yet. Run the colombia_impo_dashboard_pipeline DAG, or select Repository snapshot on the analysis pages.")
