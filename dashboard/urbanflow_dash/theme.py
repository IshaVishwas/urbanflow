"""Shared visual theme, condition color palette, and UI helpers."""

from __future__ import annotations

CONDITION_ORDER = ["normal", "moderate", "heavy", "severe", "unknown"]

CONDITION_HEX: dict[str, str] = {
    "normal": "#2ecc71",
    "moderate": "#f1c40f",
    "heavy": "#e67e22",
    "severe": "#e74c3c",
    "unknown": "#95a5a6",
}

CONDITION_RGB: dict[str, list[int]] = {
    "normal": [46, 204, 113, 210],
    "moderate": [241, 196, 15, 220],
    "heavy": [230, 126, 34, 230],
    "severe": [231, 76, 60, 240],
    "unknown": [149, 165, 166, 180],
}

CARTO_POSITRON_STYLE = "https://basemaps.cartocdn.com/gl/positron-gl-style/style.json"


def condition_color_rgb(condition: str | None) -> list[int]:
    if not condition:
        return CONDITION_RGB["unknown"]
    return CONDITION_RGB.get(str(condition).lower(), CONDITION_RGB["unknown"])
