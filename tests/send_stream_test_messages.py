
"""Envoi de messages pour tester le pipeline streaming réel."""

import json

from kafka import KafkaProducer

from src.config.settings import settings


CITY = "Lille_TEST_STREAM"


def run_test():

    producer = KafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        acks="all",
        retries=5,
    )

    measurement = {
        "city": CITY,
        "measured_at": "2026-12-08T13:15",
        "temperature_2m": 4.4,
        "relative_humidity_2m": 75,
        "precipitation": 0.0,
        "wind_speed_10m": 10.8,
        "pressure_msl": None,
    }

    completed = {
        **measurement,
        "pressure_msl": 1034.6,
    }

    conflicting = {
        **measurement,
        "temperature_2m": 99.0,
        "pressure_msl": None,
    }

    newer = {
        **completed,
        "measured_at": "2026-12-08T13:30",
        "temperature_2m": 4.7,
        "pressure_msl": 1034.2,
    }

    invalid_humidity = {
        **measurement,
        "relative_humidity_2m": 150,
    }

    messages = [
        (
            "1 - Nouvelle mesure incomplète",
            measurement,
        ),
        (
            "2 - Rejeu identique",
            measurement,
        ),
        (
            "3 - Complément de pression",
            completed,
        ),
        (
            "4 - Valeurs contradictoires",
            conflicting,
        ),
        (
            "5 - Humidité invalide",
            invalid_humidity,
        ),
        (
            "6 - JSON invalide",
            b"{invalid json",
        ),
        (
            "7 - Encodage UTF-8 invalide",
            b"\xff\xfe",
        ),
        (
            "8 - Nouvelle mesure valide après les rejets",
            newer,
        ),
        (
            "9 - Rejeu d'une ancienne mesure",
            completed,
        ),
    ]

    try:

        for description, payload in messages:

            if isinstance(payload, bytes):

                raw_value = payload

            else:

                raw_value = json.dumps(
                    payload,
                    ensure_ascii=False,
                ).encode("utf-8")

            future = producer.send(
                settings.kafka_topic,
                key=CITY.encode("utf-8"),
                value=raw_value,
            )

            metadata = future.get(timeout=10)

            print(
                f"{description} | "
                f"Partition : {metadata.partition} | "
                f"Offset : {metadata.offset}"
            )

    finally:

        producer.flush()
        producer.close()

    print("\nEnvoi des messages terminé.")
    print(f"Nombre de messages envoyés : {len(messages)}")


if __name__ == "__main__":

    run_test()
