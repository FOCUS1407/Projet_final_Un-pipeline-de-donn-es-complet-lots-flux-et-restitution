
"""Tests unitaires du client HTTP Open-Meteo."""

import json
from datetime import datetime, timezone, timedelta
from email.utils import format_datetime
from unittest.mock import patch, call

import pytest
import requests

from src.ingestion import api_client


# Réponse météo valide utilisée pendant les tests.
WEATHER_DATA = {
    "current": {
        "time": "2026-12-08T13:15",
        "temperature_2m": 4.4,
        "relative_humidity_2m": 75,
        "precipitation": 0.0,
        "wind_speed_10m": 10.8,
        "pressure_msl": 1034.6,
    }
}


def make_response(status_code, headers=None):
    """Construit une réponse HTTP simulée."""

    response = requests.Response()

    response.status_code = status_code
    response.url = api_client.settings.forecast_url

    response.headers.update(
        headers or {}
    )

    response._content = json.dumps(
        WEATHER_DATA
    ).encode("utf-8")

    return response


# =========================================
# TEST 1 : SUCCES IMMEDIAT
# =========================================

def test_success():

    with (
        patch.object(
            api_client.requests,
            "get",
            return_value=make_response(200),
        ) as mock_get,
        patch.object(
            api_client.time,
            "sleep",
        ) as mock_sleep,
    ):

        result = api_client.fetch_current_weather()

        assert result == WEATHER_DATA

        mock_get.assert_called_once_with(
            api_client.settings.forecast_url,
            params={
                "latitude": api_client.settings.latitude,
                "longitude": api_client.settings.longitude,
                "current": ",".join(
                    api_client.WEATHER_VARIABLES
                ),
                "timezone": "UTC",
            },
            timeout=20,
        )

        mock_sleep.assert_not_called()


# =========================================
# TEST 2 : ERREURS HTTP TEMPORAIRES
# =========================================

@pytest.mark.parametrize(
    "status_code",
    [429, 500, 502, 503, 504, 599],
)
def test_retryable_http_errors(status_code):

    with (
        patch.object(
            api_client.requests,
            "get",
            side_effect=[
                make_response(status_code),
                make_response(200),
            ],
        ) as mock_get,
        patch.object(
            api_client.time,
            "sleep",
        ) as mock_sleep,
    ):

        result = api_client.fetch_current_weather()

        assert result == WEATHER_DATA
        assert mock_get.call_count == 2

        mock_sleep.assert_called_once_with(2)


# =========================================
# TEST 3 : RETRY-AFTER EN SECONDES
# =========================================

def test_retry_after_seconds():

    with (
        patch.object(
            api_client.requests,
            "get",
            side_effect=[
                make_response(
                    429,
                    {"Retry-After": "30"},
                ),
                make_response(200),
            ],
        ) as mock_get,
        patch.object(
            api_client.time,
            "sleep",
        ) as mock_sleep,
    ):

        result = api_client.fetch_current_weather()

        assert result == WEATHER_DATA
        assert mock_get.call_count == 2

        mock_sleep.assert_called_once_with(30)


# =========================================
# TEST 4 : TEMPORISATION EXPONENTIELLE
# =========================================

def test_exponential_backoff():

    with (
        patch.object(
            api_client.requests,
            "get",
            side_effect=[
                make_response(500),
                make_response(502),
                make_response(503),
                make_response(200),
            ],
        ) as mock_get,
        patch.object(
            api_client.time,
            "sleep",
        ) as mock_sleep,
    ):

        result = api_client.fetch_current_weather()

        assert result == WEATHER_DATA
        assert mock_get.call_count == 4

        assert mock_sleep.call_args_list == [
            call(2),
            call(4),
            call(8),
        ]


# =========================================
# TEST 5 : ERREURS HTTP NON RECUPERABLES
# =========================================

@pytest.mark.parametrize(
    "status_code",
    [400, 401, 403, 404],
)
def test_non_retryable_http_errors(status_code):

    with (
        patch.object(
            api_client.requests,
            "get",
            return_value=make_response(status_code),
        ) as mock_get,
        patch.object(
            api_client.time,
            "sleep",
        ) as mock_sleep,
    ):

        with pytest.raises(
            requests.exceptions.HTTPError
        ) as error:

            api_client.fetch_current_weather()

        assert (
            error.value.response.status_code
            == status_code
        )

        assert mock_get.call_count == 1

        mock_sleep.assert_not_called()


# =========================================
# TEST 6 : ERREURS RESEAU
# =========================================

@pytest.mark.parametrize(
    "exception_type",
    [
        requests.exceptions.Timeout,
        requests.exceptions.ConnectionError,
    ],
)
def test_network_errors(exception_type):

    with (
        patch.object(
            api_client.requests,
            "get",
            side_effect=[
                exception_type("Erreur réseau simulée"),
                make_response(200),
            ],
        ) as mock_get,
        patch.object(
            api_client.time,
            "sleep",
        ) as mock_sleep,
    ):

        result = api_client.fetch_current_weather()

        assert result == WEATHER_DATA
        assert mock_get.call_count == 2

        mock_sleep.assert_called_once_with(2)


# =========================================
# TEST 7 : EPUISEMENT DES TENTATIVES HTTP
# =========================================

def test_max_http_attempts():

    with (
        patch.object(
            api_client.requests,
            "get",
            return_value=make_response(503),
        ) as mock_get,
        patch.object(
            api_client.time,
            "sleep",
        ) as mock_sleep,
    ):

        with pytest.raises(
            requests.exceptions.HTTPError
        ):

            api_client.fetch_current_weather()

        assert mock_get.call_count == 4

        assert mock_sleep.call_args_list == [
            call(2),
            call(4),
            call(8),
        ]


# =========================================
# TEST 8 : EPUISEMENT DES TENTATIVES RESEAU
# =========================================

@pytest.mark.parametrize(
    "exception_type",
    [
        requests.exceptions.Timeout,
        requests.exceptions.ConnectionError,
    ],
)
def test_max_network_attempts(exception_type):

    with (
        patch.object(
            api_client.requests,
            "get",
            side_effect=exception_type(
                "Erreur réseau persistante"
            ),
        ) as mock_get,
        patch.object(
            api_client.time,
            "sleep",
        ) as mock_sleep,
    ):

        with pytest.raises(exception_type):

            api_client.fetch_current_weather()

        assert mock_get.call_count == 4

        assert mock_sleep.call_args_list == [
            call(2),
            call(4),
            call(8),
        ]


# =========================================
# TEST 9 : RETRY-AFTER SOUS FORME DE DATE
# =========================================

def test_retry_after_http_date():

    fixed_now = datetime(
        2026, 12, 8, 13, 0,
        tzinfo=timezone.utc,
    )

    retry_date = fixed_now + timedelta(seconds=60)

    response = make_response(
        429,
        {
            "Retry-After": format_datetime(
                retry_date,
                usegmt=True,
            )
        },
    )

    with patch.object(
        api_client,
        "datetime",
    ) as mock_datetime:

        mock_datetime.now.return_value = fixed_now

        delay = api_client.calculate_retry_delay(
            1,
            response,
        )

        assert delay == 60


# =========================================
# TEST 10 : RETRY-AFTER INVALIDE
# =========================================

@pytest.mark.parametrize(
    "header_value",
    ["invalide", "-10", "", "abc"],
)
def test_invalid_retry_after(header_value):

    response = make_response(
        429,
        {"Retry-After": header_value},
    )

    delay = api_client.calculate_retry_delay(
        2,
        response,
    )

    assert delay == 4


# =========================================
# TEST 11 : RETRY-AFTER TROP COURT
# =========================================

def test_short_retry_after():

    response = make_response(
        429,
        {"Retry-After": "1"},
    )

    delay = api_client.calculate_retry_delay(
        3,
        response,
    )

    assert delay == 8
