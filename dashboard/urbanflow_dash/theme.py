"""Design system: colors, Plotly template, custom CSS, and sidebar branding."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import plotly.graph_objects as go
import streamlit as st

ACCENT_HEX = "#38bdf8"
BG_DARK = "#0f172a"
CARD_BG = "#1e293b"
BORDER_COLOR = "#334155"
TEXT_PRIMARY = "#f8fafc"
TEXT_MUTED = "#94a3b8"

CONDITION_ORDER = ["normal", "moderate", "heavy", "severe", "unknown"]

CONDITION_HEX: dict[str, str] = {
    "normal": "#22c55e",
    "moderate": "#eab308",
    "heavy": "#f97316",
    "severe": "#ef4444",
    "unknown": "#64748b",
}

CONDITION_LABELS: dict[str, str] = {
    "normal": "Normal",
    "moderate": "Moderate",
    "heavy": "Heavy",
    "severe": "Severe",
    "unknown": "No data",
}

CONDITION_ICONS: dict[str, str] = {
    "normal": "🟢",
    "moderate": "🟡",
    "heavy": "🟠",
    "severe": "🔴",
    "unknown": "⚪",
}

CONDITION_RGB: dict[str, list[int]] = {
    "normal": [34, 197, 94, 215],
    "moderate": [234, 179, 8, 225],
    "heavy": [249, 115, 22, 235],
    "severe": [239, 68, 68, 245],
    "unknown": [100, 116, 139, 170],
}

CRASH_COLOR_HEX = "#ef4444"
PLACEBO_COLOR_HEX = "#38bdf8"

CARTO_DARK_MATTER_STYLE = "https://basemaps.cartocdn.com/gl/dark-matter-gl-style/style.json"


def condition_color_rgb(condition: str | None) -> list[int]:
    if not condition:
        return CONDITION_RGB["unknown"]
    return CONDITION_RGB.get(str(condition).lower(), CONDITION_RGB["unknown"])


def apply_plotly_theme(fig: go.Figure, height: int | None = None) -> go.Figure:
    """Apply unified dark UrbanFlow styling to any Plotly figure."""
    layout_kwargs: dict[str, Any] = dict(
        template="plotly_dark",
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(15,23,42,0.45)",
        font=dict(family="system-ui, -apple-system, Segoe UI, Roboto, sans-serif", color=TEXT_PRIMARY, size=12),
        title=dict(font=dict(size=15, color=TEXT_PRIMARY), x=0.0, xanchor="left"),
        xaxis=dict(gridcolor="#1e293b", zerolinecolor=BORDER_COLOR, automargin=True, title_standoff=10),
        yaxis=dict(gridcolor="#1e293b", zerolinecolor=BORDER_COLOR, automargin=True, title_standoff=10),
        hoverlabel=dict(bgcolor=CARD_BG, bordercolor=ACCENT_HEX, font=dict(color=TEXT_PRIMARY)),
        margin=dict(l=56, r=20, t=48, b=48),
        legend=dict(orientation="h", yanchor="bottom", y=1.02, xanchor="right", x=1.0),
    )
    if height is not None:
        layout_kwargs["height"] = height
    fig.update_layout(**layout_kwargs)
    return fig


def inject_global_css() -> None:
    """Inject consistent card, badge, spacing, and responsive CSS."""
    st.markdown(
        """
        <style>
        .block-container {
            padding-top: 1.5rem !important;
            padding-bottom: 2.5rem !important;
        }
        [data-testid="stMetric"] {
            background-color: #1e293b;
            border: 1px solid #334155;
            border-radius: 12px;
            padding: 14px 16px;
        }
        [data-testid="stMetricLabel"] {
            font-size: 0.85rem;
            color: #94a3b8;
        }
        [data-testid="stMetricValue"] {
            font-size: 1.65rem;
            font-weight: 700;
            color: #f8fafc;
        }
        .uf-pill {
            display: inline-block;
            padding: 4px 10px;
            border-radius: 999px;
            font-size: 0.8rem;
            font-weight: 600;
            border: 1px solid #334155;
            background: #1e293b;
            color: #e2e8f0;
            margin: 2px 4px 2px 0;
        }
        .uf-pill-warn {
            border-color: #eab308;
            color: #fde047;
            background: rgba(234, 179, 8, 0.12);
        }
        .uf-pill-ok {
            border-color: #22c55e;
            color: #86efac;
            background: rgba(34, 197, 94, 0.12);
        }
        .uf-pill-bad {
            border-color: #ef4444;
            color: #fca5a5;
            background: rgba(239, 68, 68, 0.12);
        }
        .uf-card {
            background: #1e293b;
            border: 1px solid #334155;
            border-radius: 12px;
            padding: 16px 18px;
            margin-bottom: 12px;
        }
        .uf-hero-stat {
            font-size: 1.75rem;
            font-weight: 800;
            color: #38bdf8;
            line-height: 1.2;
            margin: 6px 0;
        }
        .uf-step {
            background: #1e293b;
            border: 1px solid #334155;
            border-radius: 10px;
            padding: 12px 14px;
            height: 100%;
        }
        </style>
        """,
        unsafe_allow_html=True,
    )


def render_sidebar_chrome(freshness_summary: str | None = None, is_stale: bool | None = None) -> None:
    """Render sidebar logo (large), tagline, and consistent footer."""
    assets_dir = Path(__file__).resolve().parent.parent / "assets"
    logo_path = assets_dir / "logo.svg"
    icon_path = assets_dir / "icon.svg"
    if logo_path.exists() and icon_path.exists():
        st.logo(str(logo_path), size="large", icon_image=str(icon_path))

    if freshness_summary is None or is_stale is None:
        from urbanflow_dash.data import get_data_mode, get_project_root, load_dim_links_pinned
        from urbanflow_dash.live_source import get_live_sidebar_pill

        root = get_project_root()
        try:
            dim_df, _ = load_dim_links_pinned(root)
            link_ids = tuple(dim_df["link_id"].astype(str).tolist())
        except Exception:
            link_ids = ()
        auto_label, auto_stale = get_live_sidebar_pill(str(root), link_ids)
        label = freshness_summary or auto_label
        stale_flag = auto_stale if is_stale is None else is_stale
    else:
        label = freshness_summary
        stale_flag = is_stale

    with st.sidebar:
        st.caption("NYC traffic & crash impact")
        st.markdown('<hr style="margin:0.35rem 0 0.55rem 0;border:0;border-top:1px solid #334155;">', unsafe_allow_html=True)
        pill_cls = "uf-pill uf-pill-warn" if stale_flag else "uf-pill uf-pill-ok"
        st.markdown(f'<span class="{pill_cls}">{label}</span>', unsafe_allow_html=True)
        from urbanflow_dash.data import get_data_mode

        if get_data_mode() == "demo":
            st.caption(
                "Demo snapshot of NYC Open Data, as of 11 Dec 2026 · the full pipeline "
                "(Spark, Delta, Airflow) runs locally — see GitHub"
            )
        st.caption("Data: NYC Open Data")
        st.markdown("[GitHub Repository](https://github.com/IshaVishwas/urbanflow)")
        st.caption("Built by Isha")
