"""Dashboard pages show a message, not a traceback, when project settings are unavailable."""

import pytest
import streamlit as st
from streamlit.testing.v1 import AppTest

from colombia_impo.common.config import PROJECT_ROOT

PAGES = ("Home.py", "pages/1_Cost_Overview.py", "pages/2_Comparable_Groups.py",
         "pages/3_Review_List.py", "pages/4_Model_Evaluation.py")


@pytest.mark.parametrize("page", PAGES)
def test_page_without_settings_shows_a_message(page, monkeypatch):
    monkeypatch.syspath_prepend(str(PROJECT_ROOT / "app"))
    import data_access

    def missing_settings():
        raise ValueError("Missing ['CURATED_URI']; copy .env.example to .env and fill it in")

    # A fresh checkout without .env, opened with the default published source.
    monkeypatch.setattr(data_access, "load_settings", missing_settings)
    monkeypatch.setenv("DASHBOARD_SOURCE", "published")
    st.cache_data.clear()
    app = AppTest.from_file(str(PROJECT_ROOT / "app" / page), default_timeout=30).run()
    assert not app.exception
    assert app.info or app.error
