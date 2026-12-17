"""Offline choropleth map helpers using bundled simplified GeoJSON boundaries."""

import json
import os
from typing import Any, Dict, Optional

import pandas as pd
import plotly.express as px
import streamlit as st

_ASSETS_DIR = os.path.join(os.path.dirname(os.path.dirname(__file__)), "assets")


@st.cache_resource
def load_prefectures_geojson() -> Optional[Dict[str, Any]]:
    path = os.path.join(_ASSETS_DIR, "japan_prefectures.geojson")
    if not os.path.exists(path):
        return None
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


@st.cache_resource
def load_tokyo_geojson() -> Optional[Dict[str, Any]]:
    path = os.path.join(_ASSETS_DIR, "tokyo_municipalities.geojson")
    if not os.path.exists(path):
        return None
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def render_prefecture_choropleth(
    df: pd.DataFrame,
    value_col: str,
    color_label: str,
    title: str,
    *,
    color_scale: str = "RdYlGn_r",
    midpoint: Optional[float] = None,
    hover_data: Optional[Dict[str, Any]] = None,
):
    """Build a 47-prefecture choropleth figure without external tile servers."""
    geojson = load_prefectures_geojson()
    if geojson is None or df.empty:
        return None

    plot_df = df.copy()
    plot_df["prefecture_code"] = plot_df["prefecture_code"].astype(str).str.strip().str.zfill(2)

    kwargs: Dict[str, Any] = {
        "geojson": geojson,
        "locations": "prefecture_code",
        "featureidkey": "properties.code",
        "color": value_col,
        "hover_name": "name",
        "hover_data": hover_data or {"prefecture_code": False, "transactions": ":,"},
        "color_continuous_scale": color_scale,
        "title": title,
        "labels": {value_col: color_label},
    }
    if midpoint is not None:
        kwargs["color_continuous_midpoint"] = midpoint

    fig = px.choropleth(plot_df, **kwargs)
    fig.update_geos(fitbounds="locations", visible=False)
    fig.update_layout(margin=dict(l=0, r=0, t=45, b=0), height=540)
    return fig


def render_tokyo_ward_choropleth(
    df: pd.DataFrame,
    value_col: str,
    color_label: str,
    title: str,
    *,
    color_scale: str = "RdYlGn_r",
    midpoint: Optional[float] = None,
    hover_data: Optional[Dict[str, Any]] = None,
):
    """Build a mainland Tokyo wards & cities choropleth figure."""
    geojson = load_tokyo_geojson()
    if geojson is None or df.empty:
        return None

    plot_df = df.copy()
    plot_df["municipality_code"] = plot_df["municipality_code"].astype(str).str.strip()

    kwargs: Dict[str, Any] = {
        "geojson": geojson,
        "locations": "municipality_code",
        "featureidkey": "properties.code",
        "color": value_col,
        "hover_name": "name",
        "hover_data": hover_data or {"municipality_code": False, "transactions": ":,"},
        "color_continuous_scale": color_scale,
        "title": title,
        "labels": {value_col: color_label},
    }
    if midpoint is not None:
        kwargs["color_continuous_midpoint"] = midpoint

    fig = px.choropleth(plot_df, **kwargs)
    fig.update_geos(fitbounds="locations", visible=False)
    fig.update_layout(margin=dict(l=0, r=0, t=45, b=0), height=520)
    return fig
