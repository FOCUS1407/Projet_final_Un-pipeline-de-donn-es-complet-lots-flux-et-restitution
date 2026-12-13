
"""Producteur Kafka : collecte météo et simulation historique."""

import argparse
import json
import time
from pathlib import Path

from kafka import KafkaProducer

from src.config.settings import settings
from src.ingestion.api_client import fetch_current_weather


# Chemin du fichier historique
HISTORY_FILE = (
    Path(__file__).resolve().parents[2]
    / "data"
    / "raw"
    / "weather_history.jsonl"
)


def create_producer():
    """Crée une connexion au broker Kafka."""

    return KafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        value_serializer=lambda value: json.dumps(
            value,
            ensure_ascii=False
        ).encode("utf-8"),
        key_serializer=lambda key: key.encode("utf-8"),
        retries=5,
        acks="all",
    )


def publish_measurement(producer, measurement: dict):
    """Publie une mesure météorologique dans Kafka."""

    future = producer.send(
        settings.kafka_topic,
        key=measurement["city"],
        value=measurement,
    )

    metadata = future.get(timeout=10)

    print(
        f"Mesure envoyée : {measurement['measured_at']} | "
        f"Partition : {metadata.partition} | "
        f"Offset : {metadata.offset}"
    )


def publish_weather(producer, data: dict):
    """Transforme et publie une mesure actuelle."""

    current = data["current"]

    measurement = {
        "city": settings.city,
        "measured_at": current["time"],
        "temperature_2m": current.get("temperature_2m"),
        "relative_humidity_2m": current.get(
            "relative_humidity_2m"
        ),
        "precipitation": current.get("precipitation"),
        "wind_speed_10m": current.get("wind_speed_10m"),
        "pressure_msl": current.get("pressure_msl"),
    }

    publish_measurement(producer, measurement)


def run_simulation(file_path, limit=None):
    """Rejoue les mesures historiques sans appel à l'API."""

    file_path = Path(file_path)

    if not file_path.is_file():
        raise FileNotFoundError(
            f"Fichier historique introuvable : {file_path}"
        )

    producer = create_producer()

    published_count = 0

    print("Mode simulation Kafka démarré.")
    print(f"Fichier utilisé : {file_path}")

    try:

        with file_path.open("r", encoding="utf-8") as file:

            for line in file:

                if not line.strip():
                    continue

                measurement = json.loads(line)

                publish_measurement(
                    producer,
                    measurement,
                )

                published_count += 1

                if limit is not None and published_count >= limit:
                    break

        print("\nSimulation terminée.")
        print(f"Nombre de mesures envoyées : {published_count}")

    except KeyboardInterrupt:

        print("\nSimulation interrompue.")

    finally:

        producer.flush()
        producer.close()


def run_producer():
    """Collecte périodiquement les données depuis Open-Meteo."""

    producer = create_producer()

    print("Producteur Kafka démarré.")
    print("Mode normal : collecte Open-Meteo.")

    try:

        while True:

            try:

                data = fetch_current_weather()

                publish_weather(producer, data)

            except Exception as error:

                print(
                    "Erreur pendant la collecte ou l'envoi : "
                    f"{error}"
                )

            time.sleep(settings.poll_interval_seconds)

    except KeyboardInterrupt:

        print("\nArrêt du producteur.")

    finally:

        producer.flush()
        producer.close()


if __name__ == "__main__":

    parser = argparse.ArgumentParser(
        description="Producteur Kafka météorologique"
    )

    parser.add_argument(
        "--simulation",
        action="store_true",
        help="Rejouer les données historiques sans appel API",
    )

    parser.add_argument(
        "--file",
        type=Path,
        default=HISTORY_FILE,
        help="Chemin du fichier JSON Lines historique",
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Nombre maximal de mesures à rejouer",
    )

    args = parser.parse_args()

    if args.limit is not None and args.limit <= 0:
        parser.error("--limit doit être strictement positif")

    if args.simulation:

        run_simulation(
            args.file,
            args.limit,
        )

    else:

        run_producer()
