"""Configuration, constants, tooltips, and tab definitions."""

import os

GITHUB_REPO_URL = "https://github.com/AnilDaoud/japan-realestate"
COFFEE_URL = os.getenv("COFFEE_URL", "")
MATOMO_URL = os.getenv("MATOMO_URL", "")

DATABASE_URL = os.environ.get(
    "DATABASE_URL",
    "postgresql://localhost/mlit_realestate",
)
DB_STATEMENT_TIMEOUT_MS = int(os.environ.get("DB_STATEMENT_TIMEOUT_MS", "20000"))

API_BASE_URL = os.getenv("API_BASE_URL", "http://localhost:8000").rstrip("/")
MCP_BASE_URL = API_BASE_URL.replace("/api", "/mcp") if "/api" in API_BASE_URL else f"{API_BASE_URL}/mcp"

TSUBO_TO_M2 = 3.30579
M2_TO_TSUBO = 1 / TSUBO_TO_M2

CURRENCY_OPTIONS = ["JPY", "USD", "EUR", "GBP"]
CURRENCY_SYMBOLS = {"JPY": "¥", "USD": "$", "EUR": "€", "GBP": "£"}

TAB_NAMES = [
    "charts",
    "areas",
    "snapshot",
    "cohorts",
    "micro",
    "valuation",
    "insights",
    "data",
    "quality",
]
TAB_LABELS = [
    "📈 Charts",
    "🏙️ Area Comparison",
    "🏘️ Area Snapshot",
    "📊 Cohorts",
    "📍 District",
    "💰 Valuation",
    "🔭 Insights",
    "🔌 API & MCP",
    "📊 Data Audit",
]
FILTER_DRIVEN_TABS = {"charts", "areas", "snapshot", "cohorts", "micro"}

TOOLTIPS = {
    "tsubo": "Tsubo (坪) is a traditional Japanese unit of area. 1 tsubo ≈ 3.31 m2 ≈ 35.58 sq ft. Common in real estate listings.",
    "ldk": "Japanese floor plan notation: L=Living room, D=Dining room, K=Kitchen. Example: 2LDK = 2 bedrooms + Living/Dining/Kitchen area.",
    "mansion": "In Japan, 'mansion' (マンション) refers to a concrete apartment/condo building, not a large house.",
    "chome": "Chome (丁目) is a subdivision of a district, like a block number. Example: Roppongi 1-chome.",
    "rc": "RC = Reinforced Concrete. SRC = Steel Reinforced Concrete. These are common building structure types in Japan.",
    "unit_price": "Price per square meter (¥/m2) or per tsubo. This normalizes prices across different unit sizes for comparison.",
    "building_age": "Years since construction. Older buildings typically depreciate, but location and maintenance matter.",
    "coverage_ratio": "Building Coverage Ratio (建蔽率): Max % of land that can be covered by buildings. Set by zoning.",
    "floor_area_ratio": "Floor Area Ratio (容積率): Max total floor area as % of land area. Higher = taller buildings allowed.",
}

INSIGHT_CHOICES = {
    "🔧 Renovation Premium Crossover":        "renovation",
    "📈 Volume & Price History":               "volume_price",
    "📉 Condo Depreciation Curve":             "depreciation",
    "🏗️ Structure Type Premium":               "structure",
    "📅 Quarterly Seasonality":                "seasonality",
    "⚖️ Auction & Non-Arms-Length Discount":   "auction",
    "📐 Land Shape & Road Frontage":           "land_chars",
    "🏙️ Tokyo Ward Rankings":                  "ward_rankings",
    "💎 Price Bracket Trends":                 "big_ticket",
    "🏢 Zoning Density Premium":               "zoning",
    "🌊 Post-Pandemic Rural Surge":            "rural_surge",
    "🌆 Major Cities Condo Comparison":        "city_comparison",
    "📊 Tokyo Premium Gap":                    "tokyo_premium",
    "💱 JPY vs. Foreign Currency Returns":     "fx_returns",
    "📋 Property Type Comparison":             "property_type",
}

INSIGHT_PROPERTY_TYPES = [
    "Pre-owned Condominiums, etc.",
    "Residential Land(Land Only)",
    "Pre-owned House",
    "Residential Land(Land and Building)",
]
