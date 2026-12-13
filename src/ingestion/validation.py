
"""Validation des mesures météorologiques."""

import math
from datetime import datetime


def validate_measurement(measurement: dict) -> tuple[bool, str]:
    """Vérifie qu'une mesure météo est valide."""

    # 1. Vérifier le format général.
    if not isinstance(measurement, dict):
        return False, "La mesure doit être un objet JSON"

    # 2. Vérifier les champs obligatoires.
    required_fields = [
        "city",
        "measured_at",
        "temperature_2m",
        "relative_humidity_2m",
        "precipitation",
        "wind_speed_10m",
        "pressure_msl",
    ]

    for field in required_fields:
        if field not in measurement:
            return False, f"Champ manquant : {field}"

    # 3. Vérifier la ville.
    city = measurement["city"]

    if not isinstance(city, str) or not city.strip():
        return False, "Ville manquante ou invalide"

    if len(city) > 100:
        return False, "Nom de ville trop long"

    # 4. Vérifier la date et l'heure.
    timestamp = measurement["measured_at"]

    if not isinstance(timestamp, str):
        return False, "Date invalide"

    if "T" not in timestamp:
        return False, "Date sans heure ou format ISO invalide"

    try:
        datetime.fromisoformat(timestamp)
    except (ValueError, TypeError):
        return False, "Date invalide"

    # 5. Vérifier les valeurs numériques.
    numeric_fields = [
        "temperature_2m",
        "relative_humidity_2m",
        "precipitation",
        "wind_speed_10m",
        "pressure_msl",
    ]

    for field in numeric_fields:

        value = measurement[field]

        # Les valeurs manquantes sont autorisées.
        if value is None:
            continue

        if isinstance(value, bool) or not isinstance(
            value, (int, float)
        ):
            return False, f"Valeur non numérique : {field}"

        try:
            if not math.isfinite(value):
                return False, f"Valeur non finie : {field}"
        except OverflowError:
            return False, f"Valeur numérique trop grande : {field}"

    # 6. Vérifier les limites physiques.
    humidity = measurement["relative_humidity_2m"]

    if humidity is not None and not 0 <= humidity <= 100:
        return False, "Humidité hors limites (0 à 100 %)"

    precipitation = measurement["precipitation"]

    if precipitation is not None and precipitation < 0:
        return False, "Précipitations négatives"

    wind = measurement["wind_speed_10m"]

    if wind is not None and wind < 0:
        return False, "Vitesse du vent négative"

    pressure = measurement["pressure_msl"]

    if pressure is not None and pressure <= 0:
        return False, "Pression invalide"

    return True, ""
