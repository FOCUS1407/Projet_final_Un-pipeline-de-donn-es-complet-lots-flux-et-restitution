
"""Client HTTP Open-Meteo avec gestion des erreurs temporaires."""

import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

import requests

from src.config.settings import settings


WEATHER_VARIABLES = [
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
    "pressure_msl",
]


MAX_ATTEMPTS = 4
INITIAL_RETRY_DELAY = 2
REQUEST_TIMEOUT = 20


def calculate_retry_delay(attempt: int, response=None) -> float:
    """Calcule le délai avant une nouvelle tentative."""

    delay = INITIAL_RETRY_DELAY * (2 ** (attempt - 1))

    if response is None:
        return delay

    retry_after = response.headers.get("Retry-After")

    if not retry_after:
        return delay

    retry_after = retry_after.strip()

    # Cas 1 : Retry-After exprimé en secondes.
    if retry_after.isdigit():
        return max(delay, int(retry_after))

    # Cas 2 : Retry-After exprimé sous forme de date HTTP.
    try:

        retry_date = parsedate_to_datetime(retry_after)

        if retry_date.tzinfo is None:
            retry_date = retry_date.replace(
                tzinfo=timezone.utc
            )

        remaining_seconds = (
            retry_date - datetime.now(timezone.utc)
        ).total_seconds()

        return max(delay, remaining_seconds)

    except (ValueError, TypeError, OverflowError):

        # En-tête invalide : utiliser le délai par défaut.
        return delay


def fetch_current_weather() -> dict:
    """Récupère la météo actuelle avec tentatives automatiques."""

    params = {
        "latitude": settings.latitude,
        "longitude": settings.longitude,
        "current": ",".join(WEATHER_VARIABLES),
        "timezone": "UTC",
    }

    for attempt in range(1, MAX_ATTEMPTS + 1):

        response = None

        try:

            response = requests.get(
                settings.forecast_url,
                params=params,
                timeout=REQUEST_TIMEOUT,
            )

            response.raise_for_status()

        except requests.exceptions.HTTPError as error:

            status_code = error.response.status_code

            # Réessayer uniquement pour les erreurs HTTP
            # temporaires : 429 et 5xx.
            retryable = (
                status_code == 429
                or 500 <= status_code <= 599
            )

            if not retryable:

                print(
                    f"Erreur HTTP {status_code} "
                    "non récupérable."
                )

                raise

            if attempt == MAX_ATTEMPTS:

                print(
                    f"Échec HTTP {status_code} après "
                    f"{MAX_ATTEMPTS} tentatives."
                )

                raise

            delay = calculate_retry_delay(
                attempt,
                error.response,
            )

            print(
                f"Erreur HTTP {status_code} | "
                f"Tentative {attempt}/{MAX_ATTEMPTS} | "
                f"Nouvel essai dans {delay:.1f} s."
            )

        except (
            requests.exceptions.Timeout,
            requests.exceptions.ConnectionError,
        ) as error:

            if attempt == MAX_ATTEMPTS:

                print(
                    f"Échec réseau après "
                    f"{MAX_ATTEMPTS} tentatives."
                )

                raise

            delay = calculate_retry_delay(attempt)

            print(
                f"Erreur réseau : {error} | "
                f"Tentative {attempt}/{MAX_ATTEMPTS} | "
                f"Nouvel essai dans {delay:.1f} s."
            )

        else:

            return response.json()

        time.sleep(delay)


if __name__ == "__main__":

    data = fetch_current_weather()
    current = data["current"]

    print(f"Ville : {settings.city}, {settings.country}")
    print(f"Date/heure UTC : {current['time']}")
    print(f"Température : {current['temperature_2m']} °C")
    print(f"Humidité : {current['relative_humidity_2m']} %")
    print(f"Précipitations : {current['precipitation']} mm")
    print(f"Vent : {current['wind_speed_10m']} km/h")
    print(f"Pression : {current['pressure_msl']} hPa")
