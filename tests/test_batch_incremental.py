
"""Test d'intégration de la reprise incrémentale du batch."""

import json
from datetime import datetime, date, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from contextlib import nullcontext
from unittest.mock import patch

from src.config.settings import settings
from src.database.postgres import (
    get_connection,
    get_last_batch_timestamp,
    update_batch_timestamp,
)
from src.ingestion import historical_loader as loader


class FixedDatetime(datetime):
    """Permet de simuler la date actuelle."""

    current_time = datetime(
        2026, 12, 6, 12, 0,
        tzinfo=timezone.utc,
    )

    @classmethod
    def now(cls, tz=None):
        if tz is None:
            return cls.current_time.replace(tzinfo=None)

        return cls.current_time.astimezone(tz)


def fake_weather_data(start_date, end_date):
    """Simule une réponse horaire de l'API Open-Meteo."""

    hourly = {
        "time": [],
        "temperature_2m": [],
        "relative_humidity_2m": [],
        "precipitation": [],
        "wind_speed_10m": [],
        "pressure_msl": [],
    }

    current = datetime.combine(
        start_date,
        datetime.min.time(),
    )

    end = datetime.combine(
        end_date + timedelta(days=1),
        datetime.min.time(),
    )

    while current < end:

        hourly["time"].append(
            current.isoformat(timespec="minutes")
        )

        hourly["temperature_2m"].append(4.8)
        hourly["relative_humidity_2m"].append(90)
        hourly["precipitation"].append(0.0)
        hourly["wind_speed_10m"].append(10.1)
        hourly["pressure_msl"].append(1040.7)

        current += timedelta(hours=1)

    return {"hourly": hourly}


def check_state(
    connection,
    history_file,
    expected_count,
    expected_timestamp,
):
    """Vérifie PostgreSQL, le JSONL et le point de reprise."""

    with connection.cursor() as cursor:

        cursor.execute("""
            SELECT COUNT(*)
            FROM pg_temp.weather_measurements;
        """)

        count = cursor.fetchone()[0]

        assert count == expected_count

        cursor.execute("""
            SELECT COUNT(*)
            FROM pg_temp.weather_rejections;
        """)

        assert cursor.fetchone()[0] == 0

    with history_file.open(
        "r",
        encoding="utf-8",
    ) as file:

        measurements = [
            json.loads(line)
            for line in file
            if line.strip()
        ]

    assert len(measurements) == expected_count

    keys = {
        (
            measurement["city"],
            measurement["measured_at"],
        )
        for measurement in measurements
    }

    assert len(keys) == expected_count

    last_timestamp = get_last_batch_timestamp(
        settings.city
    )

    assert last_timestamp == expected_timestamp

    print(f"Mesures PostgreSQL : {count}")
    print(f"Mesures JSONL : {len(measurements)}")
    print(f"Point de reprise : {last_timestamp.isoformat()}")
    print("Aucun doublon et aucun rejet.")


def run_test():
    """Teste trois exécutions successives du batch."""

    FixedDatetime.current_time = datetime(
        2026, 12, 6, 12, 0,
        tzinfo=timezone.utc,
    )

    with TemporaryDirectory() as directory:

        raw_dir = Path(directory) / "raw"
        history_file = raw_dir / "weather_history.jsonl"
        batch_file = raw_dir / "weather_batch.jsonl"

        with get_connection() as connection:

            # Création des trois tables temporaires.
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

                cursor.execute("""
                    CREATE TEMP TABLE weather_batch_state
                    (LIKE public.weather_batch_state
                    INCLUDING ALL);
                """)

                for table in (
                    "weather_measurements",
                    "weather_rejections",
                    "weather_batch_state",
                ):
                    cursor.execute(
                        f"SELECT COUNT(*) FROM pg_temp.{table};"
                    )

                    assert cursor.fetchone()[0] == 0

            print("Tables temporaires créées et isolées.")

            with (
                patch(
                    "src.database.postgres.get_connection",
                    return_value=nullcontext(connection),
                ),
                patch.object(loader, "RAW_DIR", raw_dir),
                patch.object(loader, "HISTORY_FILE", history_file),
                patch.object(loader, "BATCH_FILE", batch_file),
                patch.object(loader, "datetime", FixedDatetime),
                patch.object(
                    loader,
                    "fetch_historical_weather",
                    side_effect=fake_weather_data,
                ) as mock_api,
                patch.object(
                    loader.requests,
                    "get",
                    side_effect=AssertionError(
                        "Appel réseau interdit pendant le test"
                    ),
                ),
            ):

                # Initialisation du point de reprise.
                initial_timestamp = datetime(
                    2026, 12, 4, 23, 0,
                    tzinfo=timezone.utc,
                )

                update_batch_timestamp(
                    settings.city,
                    initial_timestamp,
                )

                assert (
                    get_last_batch_timestamp(settings.city)
                    == initial_timestamp
                )

                # =====================================
                # TEST 1 : NOUVELLE JOURNEE
                # =====================================

                print("\n=== TEST 1 : nouvelle journée ===")

                loader.run_batch()

                mock_api.assert_called_once_with(
                    date(2026, 12, 5),
                    date(2026, 12, 5),
                )

                check_state(
                    connection,
                    history_file,
                    24,
                    datetime(
                        2026, 12, 5, 23, 0,
                        tzinfo=timezone.utc,
                    ),
                )

                print("Test 1 réussi.")

                # =====================================
                # TEST 2 : AUCUNE NOUVELLE DONNEE
                # =====================================

                print("\n=== TEST 2 : même journée ===")

                mock_api.reset_mock()

                loader.run_batch()

                mock_api.assert_not_called()

                check_state(
                    connection,
                    history_file,
                    24,
                    datetime(
                        2026, 12, 5, 23, 0,
                        tzinfo=timezone.utc,
                    ),
                )

                print("Test 2 réussi.")

                # =====================================
                # TEST 3 : SIMULATION DU LENDEMAIN
                # =====================================

                print("\n=== TEST 3 : lendemain ===")

                FixedDatetime.current_time = datetime(
                    2026, 12, 7, 12, 0,
                    tzinfo=timezone.utc,
                )

                mock_api.reset_mock()

                loader.run_batch()

                mock_api.assert_called_once_with(
                    date(2026, 12, 6),
                    date(2026, 12, 6),
                )

                check_state(
                    connection,
                    history_file,
                    48,
                    datetime(
                        2026, 12, 6, 23, 0,
                        tzinfo=timezone.utc,
                    ),
                )

                print("Test 3 réussi.")
            
                # =====================================
                # TEST 4 : REPRISE APRES INTERRUPTION
                # =====================================

                print("\n=== TEST 4 : reprise après interruption ===")

                FixedDatetime.current_time = datetime(
                    2026, 12, 8, 12, 0,
                    tzinfo=timezone.utc,
                )

                mock_api.reset_mock()

                # Simuler une interruption avant la mise
                # à jour du point de reprise.
                with patch.object(
                    loader,
                    "update_batch_timestamp",
                    side_effect=RuntimeError(
                        "Interruption simulée"
                    ),
                ):

                    try:
                        loader.run_batch()

                    except RuntimeError as error:

                        assert str(error) == "Interruption simulée"

                        print("Interruption simulée détectée.")

                    else:
                        raise AssertionError(
                            "L'interruption attendue ne s'est pas produite."
                        )

                mock_api.assert_called_once_with(
                    date(2026, 12, 7),
                    date(2026, 12, 7),
                )

                # Vérifier l'état après interruption.
                check_state(
                    connection,
                    history_file,
                    72,
                    datetime(
                        2026, 12, 6, 23, 0,
                        tzinfo=timezone.utc,
                    ),
                )

                print("Point de reprise inchangé après interruption.")

                # Redémarrer normalement le batch.
                print("\nRedémarrage du batch...")

                mock_api.reset_mock()

                loader.run_batch()

                mock_api.assert_called_once_with(
                    date(2026, 12, 7),
                    date(2026, 12, 7),
                )

                # Vérifier l'absence de doublons et
                # la mise à jour du point de reprise.
                check_state(
                    connection,
                    history_file,
                    72,
                    datetime(
                        2026, 12, 7, 23, 0,
                        tzinfo=timezone.utc,
                    ),
                )

                print("Test 4 réussi : reprise après interruption.")

            # Annulation de la transaction de test.
            connection.rollback()

    print("\nTous les tests de reprise incrémentale sont réussis !")


if __name__ == "__main__":
    run_test()
