
"""Tests d'intégration des rejets non finis et de leur idempotence."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch
from contextlib import nullcontext

from src.database.postgres import (
    get_connection,
    insert_historical_measurements,
)


def run_test():
    """Vérifie les rejets et leur idempotence."""

    valid_measurement = {
        "city": "Lille_TEST",
        "measured_at": "2026-12-06T12:00",
        "temperature_2m": 4.8,
        "relative_humidity_2m": 90,
        "precipitation": 0.0,
        "wind_speed_10m": 10.1,
        "pressure_msl": 1040.7,
    }

    # Test 1 : température NaN.
    invalid_nan = valid_measurement.copy()
    invalid_nan["temperature_2m"] = float("nan")

    # Test 2 : pression infinie.
    invalid_inf = valid_measurement.copy()
    invalid_inf["pressure_msl"] = float("inf")

    # Test 3 : vent négatif infini.
    invalid_negative_inf = valid_measurement.copy()
    invalid_negative_inf["wind_speed_10m"] = float("-inf")

    # Test 4 : liste contenant des valeurs non finies.
    invalid_list = [
        float("nan"),
        float("inf"),
        float("-inf"),
    ]

    messages = [
        invalid_nan,
        invalid_inf,
        invalid_negative_inf,
        invalid_list,
        valid_measurement,
    ]

    with TemporaryDirectory() as directory:

        test_file = Path(directory) / "test_non_finite.jsonl"

        with test_file.open("w", encoding="utf-8") as file:

            for message in messages:

                file.write(
                    json.dumps(message, allow_nan=True) + "\n"
                )

        with get_connection() as connection:

            # Création des deux tables temporaires.
            with connection.cursor() as cursor:

                cursor.execute("""
                    CREATE TEMP TABLE weather_measurements
                    (LIKE public.weather_measurements
                    INCLUDING ALL);
                """)

                cursor.execute("""
                    CREATE TEMP TABLE weather_rejections (
                        id BIGSERIAL PRIMARY KEY,
                        raw_measurement JSONB NOT NULL,
                        rejection_reason TEXT NOT NULL,
                        rejected_at TIMESTAMPTZ
                            NOT NULL DEFAULT NOW(),

                        rejection_hash TEXT
                        GENERATED ALWAYS AS (
                            public.weather_rejection_hash(
                                raw_measurement,
                                rejection_reason
                            )
                        ) STORED UNIQUE
                    );
                """)

            # Utilisation de la connexion de test.
            with patch(
                "src.database.postgres.get_connection",
                return_value=nullcontext(connection),
            ):

                # =====================================
                # PREMIERE EXECUTION
                # =====================================

                print("Première exécution du batch...")

                inserted, rejected = (
                    insert_historical_measurements(
                        str(test_file)
                    )
                )

                print("Nombre de messages : 5")
                print(f"Mesures insérées : {inserted}")
                print(f"Mesures rejetées : {rejected}")

                assert inserted == 1
                assert rejected == 4

                with connection.cursor() as cursor:

                    cursor.execute("""
                        SELECT raw_measurement,
                               rejection_reason
                        FROM weather_rejections
                        ORDER BY id;
                    """)

                    rows = cursor.fetchall()

                    assert len(rows) == 4

                    assert (
                        rows[0][0]["temperature_2m"]
                        == "NaN"
                    )

                    assert (
                        rows[1][0]["pressure_msl"]
                        == "Infinity"
                    )

                    assert (
                        rows[2][0]["wind_speed_10m"]
                        == "-Infinity"
                    )

                    assert rows[3][0]["raw_value"] == [
                        "NaN",
                        "Infinity",
                        "-Infinity",
                    ]

                    print("\nRejets enregistrés :")

                    for raw_measurement, reason in rows:

                        print(f"- {reason}")

                        print(
                            json.dumps(
                                raw_measurement,
                                ensure_ascii=False,
                                allow_nan=False,
                            )
                        )

                    cursor.execute("""
                        SELECT COUNT(*)
                        FROM weather_measurements;
                    """)

                    assert cursor.fetchone()[0] == 1

                print("\nTest NaN réussi.")
                print("Test Infinity réussi.")
                print("Test -Infinity réussi.")
                print("Test liste invalide réussi.")
                print("Test poursuite du batch réussi.")

                # =====================================
                # DEUXIEME EXECUTION : IDEMPOTENCE
                # =====================================

                print("\nDeuxième exécution du même batch...")

                inserted, rejected = (
                    insert_historical_measurements(
                        str(test_file)
                    )
                )

                print(f"Mesures insérées : {inserted}")
                print(f"Mesures rejetées : {rejected}")

                assert inserted == 0
                assert rejected == 4

                with connection.cursor() as cursor:

                    cursor.execute("""
                        SELECT COUNT(*)
                        FROM weather_rejections;
                    """)

                    total_rejections = cursor.fetchone()[0]

                    assert total_rejections == 4

                    cursor.execute("""
                        SELECT COUNT(DISTINCT rejection_hash)
                        FROM weather_rejections;
                    """)

                    assert cursor.fetchone()[0] == 4

                    cursor.execute("""
                        SELECT COUNT(*)
                        FROM weather_measurements;
                    """)

                    assert cursor.fetchone()[0] == 1

                print(
                    f"Nombre total de rejets : "
                    f"{total_rejections}"
                )

                print("Test d'idempotence des rejets réussi.")

            # Annulation de la transaction de test.
            connection.rollback()

    print("\nTous les tests sont réussis !")


if __name__ == "__main__":
    run_test()
