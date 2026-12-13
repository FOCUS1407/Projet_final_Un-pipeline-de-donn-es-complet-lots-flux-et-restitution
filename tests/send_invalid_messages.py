
"""Test d'intégration des messages invalides dans Kafka."""

import json

from kafka import KafkaProducer

from src.config.settings import settings


def run_tests():
    """Envoie des messages invalides suivis d'une mesure valide."""

    producer = KafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        acks="all",
        retries=5,
    )

    # Mesure valide déjà présente dans PostgreSQL et Redis.
    valid_measurement = {
        "city": settings.city,
        "measured_at": "2026-12-06T18:00",
        "temperature_2m": 4.8,
        "relative_humidity_2m": 90,
        "precipitation": 0.0,
        "wind_speed_10m": 10.1,
        "pressure_msl": 1040.7,
    }

    # Test 1 : JSON mal formé.
    invalid_json = '{"city": "Lille",'

    # Test 2 : champ obligatoire manquant.
    missing_field = valid_measurement.copy()
    del missing_field["temperature_2m"]

    # Test 3 : humidité invalide.
    invalid_humidity = valid_measurement.copy()
    invalid_humidity["relative_humidity_2m"] = 150

    # Test 4 : précipitations négatives.
    invalid_precipitation = valid_measurement.copy()
    invalid_precipitation["precipitation"] = -5

    # Test 5 : date invalide.
    invalid_date = valid_measurement.copy()
    invalid_date["measured_at"] = "date-invalide"

    # Test 6 : vitesse du vent négative.
    invalid_wind = valid_measurement.copy()
    invalid_wind["wind_speed_10m"] = -20

    # Test 7 : température non numérique.
    invalid_temperature = valid_measurement.copy()
    invalid_temperature["temperature_2m"] = "inconnue"

    messages = [
        ("JSON mal formé", invalid_json),
        ("Champ manquant", missing_field),
        ("Humidité invalide", invalid_humidity),
        ("Précipitations négatives", invalid_precipitation),
        ("Date invalide", invalid_date),
        ("Vent négatif", invalid_wind),
        ("Température non numérique", invalid_temperature),
        ("Mesure valide de contrôle", valid_measurement),
    ]

    try:

        for index, (description, message) in enumerate(
            messages,
            start=1,
        ):

            if isinstance(message, str):
                payload = message.encode("utf-8")
            else:
                payload = json.dumps(
                    message,
                    ensure_ascii=False,
                ).encode("utf-8")

            future = producer.send(
                settings.kafka_topic,
                key=settings.city.encode("utf-8"),
                value=payload,
            )

            metadata = future.get(timeout=10)

            print(
                f"Test {index} : {description} | "
                f"Partition : {metadata.partition} | "
                f"Offset : {metadata.offset}"
            )

        print("\nEnvoi des messages terminé.")
        print("Messages invalides envoyés : 7")
        print("Messages valides envoyés : 1")

    finally:

        producer.flush()
        producer.close()


if __name__ == "__main__":
    run_tests()
