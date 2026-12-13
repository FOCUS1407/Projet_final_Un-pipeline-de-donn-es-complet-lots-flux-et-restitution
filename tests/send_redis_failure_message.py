
"""Publication d'une mesure pour tester la reprise après une erreur Redis."""

from src.streaming.producer import (
    create_producer,
    publish_measurement,
)


def run_test():

    measurement = {
        "city": "Lille_TEST_STREAM",
        "measured_at": "2026-12-08T13:45",
        "temperature_2m": 5.1,
        "relative_humidity_2m": 78,
        "precipitation": 0.0,
        "wind_speed_10m": 11.2,
        "pressure_msl": 1033.8,
    }

    producer = create_producer()

    try:

        publish_measurement(
            producer,
            measurement,
        )

        print(
            "Message de test de panne Redis envoyé."
        )

    finally:

        producer.flush()
        producer.close()


if __name__ == "__main__":

    run_test()
