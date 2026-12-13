
"""Test d'intégration de la mise à jour des mesures incomplètes."""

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
    """Vérifie la correction des valeurs manquantes."""

    measurement = {
        "city": "Lille_TEST",
        "measured_at": "2026-12-06T12:00",
        "temperature_2m": 4.8,
        "relative_humidity_2m": 90,
        "precipitation": 0.0,
        "wind_speed_10m": 10.1,
        "pressure_msl": None,
    }

    with TemporaryDirectory() as directory:

        test_file = Path(directory) / "test_upsert.jsonl"

        def write_measurement():
            test_file.write_text(
                json.dumps(measurement) + "\n",
                encoding="utf-8",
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

                # Vérifier que les tables temporaires sont vides.
                cursor.execute("""
                    SELECT COUNT(*)
                    FROM pg_temp.weather_measurements;
                """)

                assert cursor.fetchone()[0] == 0

                cursor.execute("""
                    SELECT COUNT(*)
                    FROM pg_temp.weather_rejections;
                """)

                assert cursor.fetchone()[0] == 0

                print("Tables temporaires créées et isolées.")

            # Utiliser la même connexion pour tous les tests.
            with patch(
                "src.database.postgres.get_connection",
                return_value=nullcontext(connection),
            ):

                # =====================================
                # TEST 1 : INSERTION INCOMPLETE
                # =====================================

                write_measurement()

                modified, rejected = (
                    insert_historical_measurements(
                        str(test_file)
                    )
                )

                assert modified == 1
                assert rejected == 0

                with connection.cursor() as cursor:

                    cursor.execute("""
                        SELECT pressure_msl
                        FROM pg_temp.weather_measurements
                        WHERE city = 'Lille_TEST';
                    """)

                    assert cursor.fetchone()[0] is None

                print("Test 1 réussi : insertion incomplète.")

                # =====================================
                # TEST 2 : COMPLETER LA PRESSION
                # =====================================

                measurement["pressure_msl"] = 1040.7

                write_measurement()

                modified, rejected = (
                    insert_historical_measurements(
                        str(test_file)
                    )
                )

                assert modified == 1
                assert rejected == 0

                with connection.cursor() as cursor:

                    cursor.execute("""
                        SELECT pressure_msl
                        FROM pg_temp.weather_measurements
                        WHERE city = 'Lille_TEST';
                    """)

                    assert cursor.fetchone()[0] == 1040.7

                print("Test 2 réussi : pression complétée.")

                # =====================================
                # TEST 3 : VERIFIER L'IDEMPOTENCE
                # =====================================

                modified, rejected = (
                    insert_historical_measurements(
                        str(test_file)
                    )
                )

                assert modified == 0
                assert rejected == 0

                print("Test 3 réussi : doublon ignoré.")

                # =====================================
                # TEST 4 : PROTEGER LES VALEURS
                # =====================================

                measurement["temperature_2m"] = 99.0
                measurement["pressure_msl"] = None

                write_measurement()

                modified, rejected = (
                    insert_historical_measurements(
                        str(test_file)
                    )
                )

                assert modified == 0
                assert rejected == 0

                with connection.cursor() as cursor:

                    cursor.execute("""
                        SELECT temperature_2m, pressure_msl
                        FROM pg_temp.weather_measurements
                        WHERE city = 'Lille_TEST';
                    """)

                    temperature, pressure = cursor.fetchone()

                    assert temperature == 4.8
                    assert pressure == 1040.7

                    cursor.execute("""
                        SELECT COUNT(*)
                        FROM pg_temp.weather_measurements;
                    """)

                    assert cursor.fetchone()[0] == 1

                    cursor.execute("""
                        SELECT COUNT(*)
                        FROM pg_temp.weather_rejections;
                    """)

                    assert cursor.fetchone()[0] == 0

                print("Test 4 réussi : valeurs existantes protégées.")

            # Annulation de la transaction de test.
            connection.rollback()

    print("\nTous les tests UPSERT sont réussis !")


if __name__ == "__main__":
    run_test()
