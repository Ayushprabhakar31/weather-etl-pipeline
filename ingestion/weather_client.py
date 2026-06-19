"""
OpenWeatherMap API client with retry logic and Pydantic validation.
Fetches current weather for configured cities with exponential backoff.
"""
import os
import time
import requests
from typing import Optional, List
from datetime import datetime, timezone
from pydantic import BaseModel, Field, field_validator
from loguru import logger


class WeatherReading(BaseModel):
    city: str
    country: str
    temperature_c: float
    feels_like_c: float
    humidity_pct: int
    pressure_hpa: int
    wind_speed_ms: float
    wind_direction_deg: int
    weather_main: str
    weather_description: str
    visibility_m: Optional[int] = None
    cloud_coverage_pct: int
    recorded_at: datetime
    ingested_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))


class WeatherAPIClient:
    BASE_URL = "https://api.openweathermap.org/data/2.5"
    MAX_RETRIES = 3
    BACKOFF_FACTOR = 2

    def __init__(self, api_key: Optional[str] = None):
        self.api_key = api_key or os.environ["OPEN_WEATHER_API_KEY"]
        self.session = requests.Session()

    def _get(self, endpoint: str, params: dict) -> dict:
        params["appid"] = self.api_key
        url = f"{self.BASE_URL}/{endpoint}"
        for attempt in range(self.MAX_RETRIES):
            try:
                resp = self.session.get(url, params=params, timeout=10)
                resp.raise_for_status()
                return resp.json()
            except requests.exceptions.RequestException as e:
                wait = self.BACKOFF_FACTOR ** attempt
                logger.warning(f"Attempt {attempt+1}/{self.MAX_RETRIES} failed: {e}. Waiting {wait}s")
                if attempt < self.MAX_RETRIES - 1:
                    time.sleep(wait)
                else:
                    raise

    def fetch_current_weather(self, city: str) -> WeatherReading:
        logger.info(f"Fetching weather for {city}")
        data = self._get("weather", {"q": city, "units": "metric"})
        return WeatherReading(
            city=data["name"],
            country=data["sys"]["country"],
            temperature_c=round(data["main"]["temp"], 2),
            feels_like_c=round(data["main"]["feels_like"], 2),
            humidity_pct=data["main"]["humidity"],
            pressure_hpa=data["main"]["pressure"],
            wind_speed_ms=data["wind"]["speed"],
            wind_direction_deg=data["wind"].get("deg", 0),
            weather_main=data["weather"][0]["main"],
            weather_description=data["weather"][0]["description"],
            visibility_m=data.get("visibility"),
            cloud_coverage_pct=data["clouds"]["all"],
            recorded_at=datetime.fromtimestamp(data["dt"], tz=timezone.utc),
        )

    def fetch_batch(self, cities: List[str]) -> List[WeatherReading]:
        results, errors = [], []
        for city in cities:
            try:
                results.append(self.fetch_current_weather(city))
            except Exception as e:
                logger.error(f"Failed to fetch {city}: {e}")
                errors.append(city)
        if errors:
            logger.warning(f"Cities with errors: {errors}")
        logger.info(f"Fetched {len(results)}/{len(cities)} cities successfully")
        return results
