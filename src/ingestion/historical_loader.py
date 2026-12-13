
"""Chargement historique et reprise incrémentale."""

import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import requests

from src.config.settings import settings
from src.database.postgres import (
    insert_historical_measurements,
    get_last_batch_timestamp,
    update_batch_timestamp,
)


RAW_DIR = Path("data/raw")
HISTORY_FILE = RAW_DIR / "weather_history.jsonl"
BATCH_FILE = RAW_DIR / "weather_batch.jsonl"

WEATHER_VARIABLES = [
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "wind_speed_10m",
    "pressure_msl",
]


def calculate_date_range():
    """Détermine la période historique à récupérer."""

    end_date = (
        datetime.now(timezone.utc).date()
        - timedelta(days=1)
    )

    last_timestamp = get_last_batch_timestamp(settings.city)

    if last_timestamp is None:

        start_date = end_date - timedelta(days=29)

        print("Première ingestion historique.")

    else:

        last_timestamp = last_timestamp.astimezone(
            timezone.utc
        )

        start_date = (
            last_timestamp + timedelta(hours=1)
        ).date()

        print(
            "Dernière progression du batch : "
            f"{last_timestamp.isoformat()}"
        )

    if start_date > end_date:
        return None, None

    return start_date, end_date


def fetch_historical_weather(start_date, end_date) -> dict:
    """Récupère les données historiques sur la période demandée."""

    params = {
        "latitude": settings.latitude,
        "longitude": settings.longitude,
        "start_date": start_date.isoformat(),
        "end_date": end_date.isoformat(),
        "hourly": ",".join(WEATHER_VARIABLES),
        "timezone": "UTC",
    }

    response = requests.get(
        settings.archive_url,
        params=params,
        timeout=60,
    )

    response.raise_for_status()

    return response.json()


def save_raw_data(data: dict) -> Path:
    """Sauvegarde les mesures du batch courant."""

    RAW_DIR.mkdir(parents=True, exist_ok=True)

    hourly = data["hourly"]

    with BATCH_FILE.open("w", encoding="utf-8") as file:

        for index, timestamp in enumerate(hourly["time"]):

            measurement = {
                "city": settings.city,
                "measured_at": timestamp,
            }

            for variable in WEATHER_VARIABLES:

                values = hourly.get(variable, [])

                measurement[variable] = (
                    values[index]
                    if index < len(values)
                    else None
                )

            file.write(
                json.dumps(
                    measurement,
                    ensure_ascii=False,
                ) + "\n"
            )

    return BATCH_FILE


def update_history_file(batch_file: Path):
    """Conserve l'historique JSONL sans doublons."""

    measurements = {}

    for file_path in [HISTORY_FILE, batch_file]:

        if not file_path.exists():
            continue

        with file_path.open("r", encoding="utf-8") as file:

            for line in file:

                if not line.strip():
                    continue

                measurement = json.loads(line)

                key = (
                    measurement["city"],
                    measurement["measured_at"],
                )

                measurements[key] = measurement

    temporary_file = HISTORY_FILE.with_suffix(".tmp")

    with temporary_file.open("w", encoding="utf-8") as file:

        for key in sorted(measurements):

            file.write(
                json.dumps(
                    measurements[key],
                    ensure_ascii=False,
                ) + "\n"
            )

    temporary_file.replace(HISTORY_FILE)

    return len(measurements)


def get_last_complete_timestamp(data, start_date, end_date):
    """Vérifie la continuité et la disponibilité des mesures."""

    hourly = data["hourly"]
    timestamps = hourly["time"]

    available = {}

    for index, timestamp in enumerate(timestamps):

        measured_at = datetime.fromisoformat(timestamp)

        if measured_at.tzinfo is None:
            measured_at = measured_at.replace(
                tzinfo=timezone.utc
            )
        else:
            measured_at = measured_at.astimezone(
                timezone.utc
            )

        complete = all(
            index < len(hourly.get(variable, []))
            and hourly[variable][index] is not None
            for variable in WEATHER_VARIABLES
        )

        available[measured_at] = complete

    expected = datetime.combine(
        start_date,
        datetime.min.time(),
        tzinfo=timezone.utc,
    )

    end = datetime.combine(
        end_date + timedelta(days=1),
        datetime.min.time(),
        tzinfo=timezone.utc,
    )

    last_complete = None

    while expected < end:

        if not available.get(expected, False):
            break

        last_complete = expected
        expected += timedelta(hours=1)

    return last_complete


def run_batch():
    """Exécute le chargement historique incrémental."""

    print("Démarrage du batch historique...")

    start_date, end_date = calculate_date_range()

    if start_date is None:

        print("Aucune nouvelle journée à récupérer.")
        print("Aucun appel à Open-Meteo effectué.")
        return

    print(f"Ville : {settings.city}")
    print(f"Date de début : {start_date}")
    print(f"Date de fin : {end_date}")

    print("Récupération des données historiques...")

    data = fetch_historical_weather(
        start_date,
        end_date,
    )

    number_of_measurements = len(data["hourly"]["time"])

    print(f"Nombre de mesures : {number_of_measurements}")

    if number_of_measurements == 0:

        print("Aucune donnée historique disponible.")
        return

    batch_file = save_raw_data(data)

    print(f"Fichier du batch : {batch_file}")

    print("Insertion des mesures dans PostgreSQL...")

    inserted, rejected = insert_historical_measurements(
        str(batch_file)
    )

    print(f"Mesures insérées ou complétées dans PostgreSQL : {inserted}")
    print(f"Mesures rejetées : {rejected}")

    if rejected > 0:

        print("Présence de mesures invalides.")
        print("Progression du batch non modifiée.")
        return

    total_history = update_history_file(batch_file)

    print(f"Fichier historique : {HISTORY_FILE}")
    print(f"Nombre total de mesures JSONL : {total_history}")

    last_timestamp = get_last_complete_timestamp(
        data,
        start_date,
        end_date,
    )

    if last_timestamp is None:

        print("Données historiques encore incomplètes.")
        print("Progression du batch non modifiée.")
        return

    update_batch_timestamp(
        settings.city,
        last_timestamp,
    )

    print(
        "Nouvelle progression du batch : "
        f"{last_timestamp.isoformat()}"
    )

    print("Batch historique terminé.")


if __name__ == "__main__":
    run_batch()
