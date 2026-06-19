"""Unit tests for WeatherAPIClient with mocked HTTP responses."""
import pytest
from unittest.mock import MagicMock, patch
from datetime import datetime, timezone
from ingestion.weather_client import WeatherAPIClient, WeatherReading

MOCK_RESPONSE = {
    "name": "Los Angeles",
    "sys": {"country": "US"},
    "main": {"temp": 22.5, "feels_like": 21.0, "humidity": 65,
             "pressure": 1013},
    "wind": {"speed": 3.2, "deg": 270},
    "weather": [{"main": "Clear", "description": "clear sky"}],
    "clouds": {"all": 5},
    "visibility": 10000,
    "dt": 1700000000,
}

@patch("ingestion.weather_client.requests.Session")
def test_fetch_current_weather(mock_session_cls):
    mock_session = MagicMock()
    mock_session_cls.return_value = mock_session
    mock_resp = MagicMock()
    mock_resp.json.return_value = MOCK_RESPONSE
    mock_session.get.return_value = mock_resp
    client = WeatherAPIClient(api_key="test_key")
    reading = client.fetch_current_weather("Los Angeles")
    assert reading.city == "Los Angeles"
    assert reading.country == "US"
    assert reading.temperature_c == 22.5
    assert reading.humidity_pct == 65

@patch("ingestion.weather_client.requests.Session")
def test_fetch_batch_handles_errors(mock_session_cls):
    mock_session = MagicMock()
    mock_session_cls.return_value = mock_session
    mock_session.get.side_effect = Exception("API error")
    client = WeatherAPIClient(api_key="test_key")
    results = client.fetch_batch(["BadCity"])
    assert results == []
