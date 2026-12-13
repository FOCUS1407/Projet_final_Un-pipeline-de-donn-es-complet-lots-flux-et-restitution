
"""Tests unitaires de la validation des mesures météo."""

import pytest

from src.ingestion.validation import validate_measurement


@pytest.fixture
def valid_measurement():
    """Fournit une mesure valide pour chaque test."""

    return {
        "city": "Lille",
        "measured_at": "2026-12-06T18:00",
        "temperature_2m": 4.8,
        "relative_humidity_2m": 90,
        "precipitation": 0.0,
        "wind_speed_10m": 10.1,
        "pressure_msl": 1040.7,
    }


def test_valid_measurement(valid_measurement):
    """Une mesure correcte doit être acceptée."""

    is_valid, reason = validate_measurement(
        valid_measurement
    )

    assert is_valid is True
    assert reason == ""


@pytest.mark.parametrize(
    "field",
    [
        "city",
        "measured_at",
        "temperature_2m",
        "relative_humidity_2m",
        "precipitation",
        "wind_speed_10m",
        "pressure_msl",
    ],
)
def test_missing_field(valid_measurement, field):
    """Chaque champ obligatoire doit être présent."""

    del valid_measurement[field]

    is_valid, reason = validate_measurement(
        valid_measurement
    )

    assert is_valid is False
    assert reason == f"Champ manquant : {field}"


@pytest.mark.parametrize(
    "field, value",
    [
        ("relative_humidity_2m", 150),
        ("relative_humidity_2m", -10),
        ("precipitation", -5),
        ("wind_speed_10m", -20),
        ("pressure_msl", 0),
        ("pressure_msl", -100),
        ("temperature_2m", "inconnue"),
        ("temperature_2m", True),
        ("temperature_2m", float("nan")),
        ("temperature_2m", float("inf")),
        ("temperature_2m", float("-inf")),
        ("measured_at", "date-invalide"),
        ("measured_at", "2026-12-06"),
        ("measured_at", None),
        ("city", ""),
        ("city", "   "),
        ("city", "A" * 101),
        ("city", None),
    ],
)
def test_invalid_values(valid_measurement, field, value):
    """Les valeurs incorrectes doivent être rejetées."""

    valid_measurement[field] = value

    is_valid, reason = validate_measurement(
        valid_measurement
    )

    assert is_valid is False
    assert reason != ""


@pytest.mark.parametrize(
    "field",
    [
        "temperature_2m",
        "relative_humidity_2m",
        "precipitation",
        "wind_speed_10m",
        "pressure_msl",
    ],
)
def test_missing_numeric_value(valid_measurement, field):
    """Une valeur numérique indisponible est autorisée."""

    valid_measurement[field] = None

    is_valid, reason = validate_measurement(
        valid_measurement
    )

    assert is_valid is True
    assert reason == ""


@pytest.mark.parametrize(
    "measurement",
    [
        None,
        [],
        "message invalide",
        123,
    ],
)
def test_invalid_format(measurement):
    """Une mesure doit être un objet JSON."""

    is_valid, reason = validate_measurement(
        measurement
    )

    assert is_valid is False
    assert reason == "La mesure doit être un objet JSON"


@pytest.mark.parametrize(
    "humidity",
    [0, 100],
)
def test_humidity_boundaries(valid_measurement, humidity):
    """Les limites 0 % et 100 % sont autorisées."""

    valid_measurement["relative_humidity_2m"] = humidity

    is_valid, reason = validate_measurement(
        valid_measurement
    )

    assert is_valid is True
    assert reason == ""
