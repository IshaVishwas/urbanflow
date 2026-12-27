"""UrbanFlow Dashboard Entrypoint — configures navigation & sidebar branding."""

from __future__ import annotations

import sys
from pathlib import Path

import streamlit as st

_DASH_DIR = str(Path(__file__).resolve().parent)
_SRC_DIR = str(Path(__file__).resolve().parent.parent / "src")
for _p in (_DASH_DIR, _SRC_DIR):
    if _p not in sys.path:
        sys.path.insert(0, _p)

st.set_page_config(page_title="UrbanFlow", page_icon=":material/traffic:", layout="wide")

pg = st.navigation(
    [
        st.Page("pages/0_Overview.py", title="Overview", icon=":material/home:", default=True),
        st.Page("pages/1_Live_Map.py", title="Live Map", icon=":material/map:"),
        st.Page("pages/2_Road_Explorer.py", title="Road Explorer", icon=":material/route:"),
        st.Page("pages/3_Crash_Impact.py", title="Crash Impact", icon=":material/car_crash:"),
        st.Page("pages/4_Pipeline_Health.py", title="Pipeline Health", icon=":material/monitor_heart:"),
        st.Page("pages/5_About_and_Method.py", title="About & Method", icon=":material/info:"),
    ]
)
pg.run()
