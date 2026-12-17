"""
Python client for Japan Real Estate Analytics API.
Can be used by Streamlit app or external scripts.
"""

from typing import Any, Dict, List, Optional

import requests


def _build_filter_params(
    *,
    prefecture_code: Optional[str] = None,
    municipality_codes: Optional[str] = None,
    districts: Optional[str] = None,
    property_types: Optional[str] = None,
    structures: Optional[str] = None,
    floor_plans: Optional[str] = None,
    year_min: Optional[int] = None,
    year_max: Optional[int] = None,
    price_min: Optional[float] = None,
    price_max: Optional[float] = None,
    area_min: Optional[float] = None,
    area_max: Optional[float] = None,
    building_year_min: Optional[int] = None,
    building_year_max: Optional[int] = None,
    unit_price_min: Optional[float] = None,
    unit_price_max: Optional[float] = None,
    **extra: Any,
) -> Dict[str, Any]:
    """Assemble query parameter dictionary omitting None values."""
    raw = {
        "prefecture_code": prefecture_code,
        "municipality_codes": municipality_codes,
        "districts": districts,
        "property_types": property_types,
        "structures": structures,
        "floor_plans": floor_plans,
        "year_min": year_min,
        "year_max": year_max,
        "price_min": price_min,
        "price_max": price_max,
        "area_min": area_min,
        "area_max": area_max,
        "building_year_min": building_year_min,
        "building_year_max": building_year_max,
        "unit_price_min": unit_price_min,
        "unit_price_max": unit_price_max,
        **extra,
    }
    return {k: v for k, v in raw.items() if v is not None}


class APIClient:
    def __init__(self, base_url: str = "http://localhost:8000", timeout: int = 30):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout
        self.session = requests.Session()

    def _request(self, method: str, endpoint: str, **kwargs: Any) -> Any:
        """Make an HTTP request to the API."""
        url = f"{self.base_url}{endpoint}"
        kwargs.setdefault("timeout", self.timeout)
        response = self.session.request(method, url, **kwargs)
        response.raise_for_status()
        return response.json()

    def get(self, endpoint: str, **kwargs: Any) -> Any:
        """GET request."""
        return self._request("GET", endpoint, **kwargs)

    # Reference Data
    def get_prefectures(self) -> List[Dict]:
        """Get all prefectures."""
        return self.get("/prefectures")

    def get_municipalities(self, prefecture_code: str) -> List[Dict]:
        """Get municipalities for a prefecture."""
        return self.get("/municipalities", params={"prefecture_code": prefecture_code})

    def get_districts(self, municipality_codes: str) -> List[Dict]:
        """Get districts for municipalities (comma-separated)."""
        return self.get("/districts", params={"municipality_codes": municipality_codes})

    def get_property_types(self) -> List[str]:
        """Get all property types."""
        return self.get("/property-types")

    def get_structures(self) -> List[str]:
        """Get all structure types."""
        return self.get("/structures")

    def get_floor_plans(self) -> List[str]:
        """Get all floor plans."""
        return self.get("/floor-plans")

    def get_year_range(self) -> Dict:
        """Get min/max transaction years."""
        return self.get("/year-range")

    def get_building_year_range(self) -> Dict:
        """Get min/max building years."""
        return self.get("/building-year-range")

    # Statistics
    def get_stats(self) -> List[Dict]:
        """Get stats by year and quarter."""
        return self.get("/stats")

    def get_stats_summary(self) -> Dict:
        """Get overall statistics."""
        return self.get("/stats/summary")

    # Transactions
    def get_transactions(
        self,
        prefecture_code: Optional[str] = None,
        municipality_codes: Optional[str] = None,
        districts: Optional[str] = None,
        property_types: Optional[str] = None,
        year_min: Optional[int] = None,
        year_max: Optional[int] = None,
        price_min: Optional[float] = None,
        price_max: Optional[float] = None,
        area_min: Optional[float] = None,
        area_max: Optional[float] = None,
        limit: int = 1000,
        offset: int = 0,
        *,
        structures: Optional[str] = None,
        floor_plans: Optional[str] = None,
        building_year_min: Optional[int] = None,
        building_year_max: Optional[int] = None,
        unit_price_min: Optional[float] = None,
        unit_price_max: Optional[float] = None,
    ) -> Dict:
        """Query transactions with filters."""
        params = _build_filter_params(
            prefecture_code=prefecture_code,
            municipality_codes=municipality_codes,
            districts=districts,
            property_types=property_types,
            structures=structures,
            floor_plans=floor_plans,
            year_min=year_min,
            year_max=year_max,
            price_min=price_min,
            price_max=price_max,
            area_min=area_min,
            area_max=area_max,
            building_year_min=building_year_min,
            building_year_max=building_year_max,
            unit_price_min=unit_price_min,
            unit_price_max=unit_price_max,
            limit=limit,
            offset=offset,
        )
        return self.get("/transactions", params=params)

    # Price Analysis
    def get_price_trends(
        self,
        prefecture_code: Optional[str] = None,
        municipality_codes: Optional[str] = None,
        districts: Optional[str] = None,
        property_types: Optional[str] = None,
        frequency: str = "Quarterly",
        *,
        structures: Optional[str] = None,
        floor_plans: Optional[str] = None,
        year_min: Optional[int] = None,
        year_max: Optional[int] = None,
        price_min: Optional[float] = None,
        price_max: Optional[float] = None,
        area_min: Optional[float] = None,
        area_max: Optional[float] = None,
        building_year_min: Optional[int] = None,
        building_year_max: Optional[int] = None,
        unit_price_min: Optional[float] = None,
        unit_price_max: Optional[float] = None,
    ) -> List[Dict]:
        """Get historical price trends."""
        params = _build_filter_params(
            prefecture_code=prefecture_code,
            municipality_codes=municipality_codes,
            districts=districts,
            property_types=property_types,
            structures=structures,
            floor_plans=floor_plans,
            year_min=year_min,
            year_max=year_max,
            price_min=price_min,
            price_max=price_max,
            area_min=area_min,
            area_max=area_max,
            building_year_min=building_year_min,
            building_year_max=building_year_max,
            unit_price_min=unit_price_min,
            unit_price_max=unit_price_max,
            frequency=frequency,
        )
        return self.get("/price-trends", params=params)

    def get_median_price(
        self,
        prefecture_code: Optional[str] = None,
        municipality_codes: Optional[str] = None,
        property_types: Optional[str] = None,
        *,
        districts: Optional[str] = None,
        structures: Optional[str] = None,
        floor_plans: Optional[str] = None,
        year_min: Optional[int] = None,
        year_max: Optional[int] = None,
        price_min: Optional[float] = None,
        price_max: Optional[float] = None,
        area_min: Optional[float] = None,
        area_max: Optional[float] = None,
        building_year_min: Optional[int] = None,
        building_year_max: Optional[int] = None,
        unit_price_min: Optional[float] = None,
        unit_price_max: Optional[float] = None,
    ) -> Dict:
        """Get latest median price."""
        params = _build_filter_params(
            prefecture_code=prefecture_code,
            municipality_codes=municipality_codes,
            districts=districts,
            property_types=property_types,
            structures=structures,
            floor_plans=floor_plans,
            year_min=year_min,
            year_max=year_max,
            price_min=price_min,
            price_max=price_max,
            area_min=area_min,
            area_max=area_max,
            building_year_min=building_year_min,
            building_year_max=building_year_max,
            unit_price_min=unit_price_min,
            unit_price_max=unit_price_max,
        )
        return self.get("/median-price", params=params)

    def get_price_by_district(
        self,
        prefecture_code: Optional[str] = None,
        municipality_codes: Optional[str] = None,
        property_types: Optional[str] = None,
        limit: int = 50,
        *,
        districts: Optional[str] = None,
        structures: Optional[str] = None,
        floor_plans: Optional[str] = None,
        year_min: Optional[int] = None,
        year_max: Optional[int] = None,
        price_min: Optional[float] = None,
        price_max: Optional[float] = None,
        area_min: Optional[float] = None,
        area_max: Optional[float] = None,
        building_year_min: Optional[int] = None,
        building_year_max: Optional[int] = None,
        unit_price_min: Optional[float] = None,
        unit_price_max: Optional[float] = None,
    ) -> List[Dict]:
        """Get median prices by district."""
        params = _build_filter_params(
            prefecture_code=prefecture_code,
            municipality_codes=municipality_codes,
            districts=districts,
            property_types=property_types,
            structures=structures,
            floor_plans=floor_plans,
            year_min=year_min,
            year_max=year_max,
            price_min=price_min,
            price_max=price_max,
            area_min=area_min,
            area_max=area_max,
            building_year_min=building_year_min,
            building_year_max=building_year_max,
            unit_price_min=unit_price_min,
            unit_price_max=unit_price_max,
            limit=limit,
        )
        return self.get("/price-by-district", params=params)

    def get_area_snapshot(
        self,
        municipality_codes: str,
        district_limit: int = 10,
        *,
        prefecture_code: Optional[str] = None,
        districts: Optional[str] = None,
        property_types: Optional[str] = None,
        structures: Optional[str] = None,
        floor_plans: Optional[str] = None,
        year_min: Optional[int] = None,
        year_max: Optional[int] = None,
        price_min: Optional[float] = None,
        price_max: Optional[float] = None,
        area_min: Optional[float] = None,
        area_max: Optional[float] = None,
        building_year_min: Optional[int] = None,
        building_year_max: Optional[int] = None,
        unit_price_min: Optional[float] = None,
        unit_price_max: Optional[float] = None,
    ) -> Dict:
        """Get a one-stop Area Snapshot for up to 3 municipalities."""
        params = _build_filter_params(
            municipality_codes=municipality_codes,
            district_limit=district_limit,
            prefecture_code=prefecture_code,
            districts=districts,
            property_types=property_types,
            structures=structures,
            floor_plans=floor_plans,
            year_min=year_min,
            year_max=year_max,
            price_min=price_min,
            price_max=price_max,
            area_min=area_min,
            area_max=area_max,
            building_year_min=building_year_min,
            building_year_max=building_year_max,
            unit_price_min=unit_price_min,
            unit_price_max=unit_price_max,
        )
        return self.get("/area-snapshot", params=params)

    def get_valuation(
        self,
        municipality_code: str,
        area_m2: float,
        *,
        property_type: str = "Pre-owned Condominiums, etc.",
        building_year: Optional[int] = None,
        floor_plan: Optional[str] = None,
        district_name: Optional[str] = None,
        listing_price: Optional[float] = None,
    ) -> Dict:
        """Estimate market value (p25/p50/p75) for a property."""
        params: Dict[str, Any] = {
            "municipality_code": municipality_code,
            "area_m2": area_m2,
            "property_type": property_type,
        }
        if building_year is not None:
            params["building_year"] = building_year
        if floor_plan:
            params["floor_plan"] = floor_plan
        if district_name:
            params["district_name"] = district_name
        if listing_price is not None:
            params["listing_price"] = listing_price
        return self.get("/valuation", params=params)

    def health_check(self) -> Dict:
        """Check API health."""
        return self.get("/health")
