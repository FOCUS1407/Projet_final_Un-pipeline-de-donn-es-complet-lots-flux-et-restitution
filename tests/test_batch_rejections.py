
"""Test d'intégration des rejets du batch historique."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory

from src.database.postgres import (
    insert_historical_measurements,
)


def run_test():
    """Teste l'insertion de mesures valides et invalides."""

    valid_measurement = {
        "city": "Lille",
        "measured_at": "2026-12-06T18:00",
        "temperature_2m": 4.8,
        "relative_humidity_2m": 90,
        "precipitation": 0.0,
        "wind_speed_10m": 10.1,
        "pressure_msl": 1040.7,
    }

    # Test 1 : champ obligatoire manquant.
    missing_field = valid_measurement.copy()
    del missing_field["temperature_2m"]

    # Test 2 : humidité invalide.
    invalid_humidity = valid_measurement.copy()
    invalid_humidity["relative_humidity_2m"] = 150

    # Test 3 : précipitations négatives.
    invalid_precipitation = valid_measurement.copy()
    invalid_precipitation["precipitation"] = -5

    # Test 4 : date invalide.
    invalid_date = valid_measurement.copy()
    invalid_date["measured_at"] = "date-invalide"

    # Test 5 : JSON mal formé.
    invalid_json = '{"city": "Lille",'

    # Test 6 : format JSON incorrect.
    invalid_format = [1, 2, 3]

    # Test 7 : mesure valide déjà présente.
    messages = [
        missing_field,
        invalid_humidity,
        invalid_precipitation,
        invalid_date,
        invalid_json,
        invalid_format,
        valid_measurement,
    ]

    with TemporaryDirectory() as directory:

        test_file = Path(directory) / "test_batch.jsonl"

        with test_file.open("w", encoding="utf-8") as file:

            for message in messages:

                if isinstance(message, str):
                    file.write(message + "\n")
                else:
                    file.write(
                        json.dumps(
                            message,
                            ensure_ascii=False,
                        ) + "\n"
                    )

        print("Démarrage du test des rejets du batch.")
        print("Nombre de mesures de test : 7")

        inserted, rejected = insert_historical_measurements(
            str(test_file)
        )

        print(f"Mesures insérées : {inserted}")
        print(f"Mesures rejetées : {rejected}")

        assert inserted == 0, "Insertion inattendue."
        assert rejected == 6, "Nombre de rejets incorrect."

        print("Test des rejets du batch réussi !")


if __name__ == "__main__":
    run_test()
