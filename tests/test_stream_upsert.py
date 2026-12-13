
"""Tests d'intégration de l'UPSERT PostgreSQL pour le streaming."""

from contextlib import nullcontext
from unittest.mock import patch

from src.database.postgres import (
    get_connection,
    upsert_stream_measurement,
)


def run_test():

    measurement = {
        "city": "Lille_TEST",
        "measured_at": "2026-12-08T13:15",
        "temperature_2m": 4.4,
        "relative_humidity_2m": 75,
        "precipitation": 0.0,
        "wind_speed_10m": 10.8,
        "pressure_msl": None,
    }

    with get_connection() as connection:

        with connection.cursor() as cursor:

            # Créer une table temporaire isolée.
            cursor.execute("""
                CREATE TEMP TABLE weather_measurements (
                    LIKE public.weather_measurements
                    INCLUDING ALL
                );
            """)

            cursor.execute("""
                SELECT COUNT(*)
                FROM pg_temp.weather_measurements;
            """)

            assert cursor.fetchone()[0] == 0

            print("Table temporaire créée et isolée.")

            # Utiliser uniquement la connexion de test.
            with patch(
                "src.database.postgres.get_connection",
                return_value=nullcontext(connection),
            ):

                # =====================================
                # TEST 1 : INSERTION INCOMPLETE
                # =====================================

                modified, stored = upsert_stream_measurement(
                    measurement
                )

                assert modified == 1
                assert stored["city"] == "Lille_TEST"
                assert stored["temperature_2m"] == 4.4
                assert stored["pressure_msl"] is None

                assert (
                    stored["measured_at"]
                    == "2026-12-08T13:15:00+00:00"
                )

                print(
                    "Test 1 réussi : insertion incomplète."
                )

                # =====================================
                # TEST 2 : REJEU DU MEME MESSAGE
                # =====================================

                modified, replayed = upsert_stream_measurement(
                    measurement
                )

                assert modified == 0
                assert replayed == stored

                print(
                    "Test 2 réussi : doublon ignoré."
                )

                # =====================================
                # TEST 3 : COMPLEMENT D'UNE VALEUR NULL
                # =====================================

                completed = {
                    **measurement,
                    "pressure_msl": 1034.6,
                }

                modified, stored = upsert_stream_measurement(
                    completed
                )

                assert modified == 1
                assert stored["pressure_msl"] == 1034.6
                assert stored["temperature_2m"] == 4.4

                print(
                    "Test 3 réussi : pression complétée."
                )

                # =====================================
                # TEST 4 : PROTECTION DES VALEURS
                # =====================================

                conflicting = {
                    **measurement,
                    "temperature_2m": 99.0,
                    "relative_humidity_2m": 50,
                    "pressure_msl": None,
                }

                modified, stored = upsert_stream_measurement(
                    conflicting
                )

                assert modified == 0
                assert stored["temperature_2m"] == 4.4
                assert stored["relative_humidity_2m"] == 75
                assert stored["pressure_msl"] == 1034.6

                print(
                    "Test 4 réussi : valeurs existantes protégées."
                )

                # =====================================
                # TEST 5 : NORMALISATION UTC
                # =====================================

                equivalent_timestamp = {
                    **completed,
                    "measured_at": "2026-12-08T14:15:00+01:00",
                }

                modified, stored = upsert_stream_measurement(
                    equivalent_timestamp
                )

                assert modified == 0

                assert (
                    stored["measured_at"]
                    == "2026-12-08T13:15:00+00:00"
                )

                assert stored["pressure_msl"] == 1034.6

                print(
                    "Test 5 réussi : normalisation UTC."
                )

                # =====================================
                # TEST 6 : NOUVELLE MESURE
                # =====================================

                new_measurement = {
                    **completed,
                    "measured_at": "2026-12-08T13:30",
                    "temperature_2m": 4.7,
                }

                modified, stored = upsert_stream_measurement(
                    new_measurement
                )

                assert modified == 1
                assert stored["temperature_2m"] == 4.7

                assert (
                    stored["measured_at"]
                    == "2026-12-08T13:30:00+00:00"
                )

                print(
                    "Test 6 réussi : nouvelle mesure insérée."
                )

                # =====================================
                # VERIFICATION FINALE
                # =====================================

                cursor.execute("""
                    SELECT COUNT(*)
                    FROM pg_temp.weather_measurements;
                """)

                total = cursor.fetchone()[0]

                assert total == 2

                cursor.execute("""
                    SELECT COUNT(*)
                    FROM (
                        SELECT city, measured_at
                        FROM pg_temp.weather_measurements
                        GROUP BY city, measured_at
                        HAVING COUNT(*) > 1
                    ) AS duplicates;
                """)

                duplicates = cursor.fetchone()[0]

                assert duplicates == 0

                print(f"Nombre total de mesures : {total}")
                print(f"Nombre de doublons : {duplicates}")

        # Annuler la transaction de test.
        connection.rollback()

    print("\nTous les tests UPSERT streaming sont réussis !")


if __name__ == "__main__":

    run_test()
