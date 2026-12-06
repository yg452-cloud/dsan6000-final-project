"""Show C's validation and holdout metrics with explicit provenance."""
import streamlit as st
from data_access import data_source, load_model_errors, published_manifest

st.set_page_config(page_title="Model Evaluation", layout="wide")
st.title("Model Evaluation")
source = data_source()
try:
    trained = source != "snapshot" and published_manifest()["c_results"]["individual_review_records_available"]
except (OSError, ValueError):
    st.info("Dashboard data is not available yet. Check the Airflow run, or select Repository snapshot.")
    st.stop()
st.caption("Trained on 2022, validated on 2023, evaluated on 2024. " +
           ("Models saved in your bucket; these metrics are from their last training/evaluation run." if trained else "Reused reference results; no new training."))
split = st.selectbox("Evaluation split", ["validation", "holdout"])
try:
    errors = load_model_errors(split, source)
except (OSError, ValueError):
    st.error("Could not load model evaluation results. Check S3 access or select Repository snapshot.")
    st.stop()
st.dataframe(errors, hide_index=True)
st.bar_chart(errors.set_index("model")[["log_mae", "log_rmse"]])
st.caption("Errors are measured on log(1 + freight USD); lower values indicate better predictive accuracy.")
