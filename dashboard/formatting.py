"""Unified currency, tsubo, vectorized DataFrame conversion, and Matomo visitor helpers."""

import os
from typing import Dict, Optional, Tuple

import pandas as pd
import requests
import streamlit as st

from dashboard.config import CURRENCY_SYMBOLS, MATOMO_URL, TSUBO_TO_M2


def get_currency_symbol(currency: str) -> str:
    return CURRENCY_SYMBOLS.get(currency, "¥")


def get_unit_label(currency: str = "JPY", use_tsubo: bool = False) -> str:
    unit = "tsubo" if use_tsubo else "m2"
    return f"{currency}/{unit}" if currency != "JPY" else f"¥/{unit}"


def convert_to_tsubo(price_per_m2: Optional[float]) -> Optional[float]:
    if price_per_m2 is None:
        return None
    return float(price_per_m2) * TSUBO_TO_M2


def convert_price(
    price_jpy: Optional[float],
    currency: str = "JPY",
    fx_rates: Optional[Dict[Tuple[int, int], float]] = None,
    current_fx_rate: Optional[float] = None,
    year: Optional[int] = None,
    quarter: Optional[int] = None,
) -> Optional[float]:
    """Convert a JPY scalar using historical (year, quarter) FX rate when available."""
    if price_jpy is None or pd.isna(price_jpy):
        return None
    price = float(price_jpy)
    if currency == "JPY":
        return price

    rate: Optional[float] = None
    if fx_rates and year is not None and quarter is not None:
        rate = fx_rates.get((int(year), int(quarter)))
    if rate is None:
        rate = current_fx_rate
    return price * rate if rate is not None else price


def convert_scalar_price(
    price_jpy: Optional[float],
    currency: str = "JPY",
    current_fx_rate: Optional[float] = None,
    use_tsubo: bool = False,
    is_unit_price: bool = True,
    fx_rates: Optional[Dict[Tuple[int, int], float]] = None,
    year: Optional[int] = None,
    quarter: Optional[int] = None,
) -> Optional[float]:
    """Convert a JPY scalar to active currency and optional per-tsubo unit."""
    val = convert_price(
        price_jpy,
        currency=currency,
        fx_rates=fx_rates,
        current_fx_rate=current_fx_rate,
        year=year,
        quarter=quarter,
    )
    if val is None:
        return None
    if is_unit_price and use_tsubo:
        val = val * TSUBO_TO_M2
    return val


def convert_series_fx(
    df: pd.DataFrame,
    price_col: str,
    *,
    currency: str = "JPY",
    fx_rates: Optional[Dict[Tuple[int, int], float]] = None,
    current_fx_rate: Optional[float] = None,
    use_tsubo: bool = False,
    is_unit_price: bool = True,
    year_col: Optional[str] = "transaction_year",
    quarter_col: Optional[str] = "transaction_quarter",
) -> pd.Series:
    """Vectorized currency & tsubo conversion for a DataFrame price column."""
    series = pd.to_numeric(df[price_col], errors="coerce").astype(float)

    if currency != "JPY":
        if (
            fx_rates
            and year_col
            and year_col in df.columns
        ):
            years = df[year_col].astype("Int64")
            if quarter_col and quarter_col in df.columns:
                quarters = df[quarter_col].fillna(2).astype("Int64")
            else:
                quarters = pd.Series(2, index=df.index, dtype="Int64")
            keys = list(zip(years.tolist(), quarters.tolist()))
            fallback = current_fx_rate if current_fx_rate is not None else 1.0
            rates = pd.Series([fx_rates.get(k, fallback) for k in keys], index=df.index, dtype=float)
            series = series * rates
        elif current_fx_rate is not None:
            series = series * float(current_fx_rate)

    if is_unit_price and use_tsubo:
        series = series * TSUBO_TO_M2

    return series


def format_price(
    price: Optional[float],
    currency: str = "JPY",
    use_tsubo: bool = False,
    fx_rates: Optional[Dict[Tuple[int, int], float]] = None,
    current_fx_rate: Optional[float] = None,
    year: Optional[int] = None,
    quarter: Optional[int] = None,
    is_unit_price: bool = True,
) -> str:
    """Format price with currency symbol and optional tsubo conversion."""
    converted = convert_scalar_price(
        price,
        currency=currency,
        current_fx_rate=current_fx_rate,
        use_tsubo=use_tsubo,
        is_unit_price=is_unit_price,
        fx_rates=fx_rates,
        year=year,
        quarter=quarter,
    )
    if converted is None:
        return "N/A"
    symbol = get_currency_symbol(currency)
    return f"{symbol}{converted:,.0f}"


@st.cache_data(ttl=86400)
def get_matomo_visitors() -> Optional[int]:
    """Fetch visitor count for /japan-realestate page from Matomo."""
    try:
        api_key = os.getenv("MATOMO_API_KEY")
        if not api_key or not MATOMO_URL:
            return None

        response = requests.post(
            f"{MATOMO_URL}/index.php",
            data={
                "module": "API",
                "method": "Actions.getPageUrls",
                "idSite": 1,
                "period": "range",
                "date": "2020-01-01,today",
                "format": "json",
                "token_auth": api_key,
            },
            timeout=5,
        )
        data = response.json()
        if isinstance(data, list):
            for page in data:
                if "japan-realestate" in page.get("label", ""):
                    return page.get("nb_visits", 0)
        return None
    except Exception:
        return None
