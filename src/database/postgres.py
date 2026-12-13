
"""Connexion et opérations avec PostgreSQL."""

import json
import math
from datetime import datetime, timezone

import psycopg
from psycopg.types.json import Jsonb

from src.config.settings import settings
from src.ingestion.validation import validate_measurement


def get_connection():
    """Établit une connexion à PostgreSQL."""

    return psycopg.connect(
        host=settings.postgres_host,
        port=settings.postgres_port,
        dbname=settings.postgres_db,
        user=settings.postgres_user,
        password=settings.postgres_password,
    )


def insert_weather(data: dict):
    """Insère la mesure météo actuelle."""

    current = data["current"]

    query = """
        INSERT INTO weather_measurements (
            city,
            measured_at,
            temperature_2m,
            relative_humidity_2m,
            precipitation,
            wind_speed_10m,
            pressure_msl
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (city, measured_at) DO NOTHING;
    """

    with get_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                query,
                (
                    settings.city,
                    current["time"],
                    current.get("temperature_2m"),
                    current.get("relative_humidity_2m"),
                    current.get("precipitation"),
                    current.get("wind_speed_10m"),
                    current.get("pressure_msl"),
                ),
            )

    print("Mesure météo traitée dans PostgreSQL !")


def sanitize_for_jsonb(value):
    """Convertit les valeurs non finies en chaînes compatibles JSONB."""

    if isinstance(value, float):

        if math.isnan(value):
            return "NaN"

        if math.isinf(value):
            if value > 0:
                return "Infinity"

            return "-Infinity"

    if isinstance(value, dict):
        return {
            key: sanitize_for_jsonb(item)
            for key, item in value.items()
        }

    if isinstance(value, list):
        return [
            sanitize_for_jsonb(item)
            for item in value
        ]

    return value


def insert_historical_measurements(jsonl_path: str) -> tuple[int, int]:
    """
    Insère les mesures valides dans weather_measurements.
    Enregistre les mesures invalides dans weather_rejections.

    Retourne :
        - le nombre de mesures insérées ;
        - le nombre de mesures rejetées.
    """

    inserted_count = 0
    rejected_count = 0

    insert_query = """
        INSERT INTO weather_measurements (
            city,
            measured_at,
            temperature_2m,
            relative_humidity_2m,
            precipitation,
            wind_speed_10m,
            pressure_msl
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        
    ON CONFLICT (city, measured_at)
    DO UPDATE SET
    temperature_2m = COALESCE(
        weather_measurements.temperature_2m,
        EXCLUDED.temperature_2m
    ),
    relative_humidity_2m = COALESCE(
        weather_measurements.relative_humidity_2m,
        EXCLUDED.relative_humidity_2m
    ),
    precipitation = COALESCE(
        weather_measurements.precipitation,
        EXCLUDED.precipitation
    ),
    wind_speed_10m = COALESCE(
        weather_measurements.wind_speed_10m,
        EXCLUDED.wind_speed_10m
    ),
    pressure_msl = COALESCE(
        weather_measurements.pressure_msl,
        EXCLUDED.pressure_msl
    )
    WHERE
    (
        weather_measurements.temperature_2m IS NULL
        AND EXCLUDED.temperature_2m IS NOT NULL
    )
    OR (
        weather_measurements.relative_humidity_2m IS NULL
        AND EXCLUDED.relative_humidity_2m IS NOT NULL
    )
    OR (
        weather_measurements.precipitation IS NULL
        AND EXCLUDED.precipitation IS NOT NULL
    )
    OR (
        weather_measurements.wind_speed_10m IS NULL
        AND EXCLUDED.wind_speed_10m IS NOT NULL
    )
    OR (
        weather_measurements.pressure_msl IS NULL
        AND EXCLUDED.pressure_msl IS NOT NULL
    );

    """

    reject_query = """
    INSERT INTO weather_rejections (
        raw_measurement,
        rejection_reason
    )
    VALUES (%s, %s)
    ON CONFLICT (rejection_hash) DO NOTHING;
"""

    with open(jsonl_path, "r", encoding="utf-8") as file:
        with get_connection() as connection:
            with connection.cursor() as cursor:

                for line_number, line in enumerate(file, start=1):

                    # 1. Vérifier que la ligne est un JSON valide
                    try:
                        measurement = json.loads(line)

                    except json.JSONDecodeError:
                        cursor.execute(
                            reject_query,
                            (
                                Jsonb({
                                    "raw_line": line.rstrip("\n")
                                }),
                                f"JSON invalide à la ligne {line_number}",
                            ),
                        )

                        rejected_count += 1
                        continue

                    # 2. Vérifier que le JSON est un objet
                    if not isinstance(measurement, dict):
                        cursor.execute(
                            reject_query,
                            (
                                Jsonb({
                                "raw_value": sanitize_for_jsonb(measurement)
                            }),
                                f"Format invalide à la ligne {line_number}",
                            ),
                        )

                        rejected_count += 1
                        continue

                    # 3. Valider les données météo
                    is_valid, reason = validate_measurement(measurement)

                    
                    if not is_valid:

                        safe_measurement = sanitize_for_jsonb(measurement)

                        cursor.execute(
                            reject_query,
                            (Jsonb(safe_measurement), reason),
                        )

                        rejected_count += 1
                        continue


                    # 4. Convertir la date en datetime UTC
                    measured_at = datetime.fromisoformat(
                        measurement["measured_at"]
                    )

                    if measured_at.tzinfo is None:
                        measured_at = measured_at.replace(
                            tzinfo=timezone.utc
                        )

                    # 5. Insérer la mesure valide
                    cursor.execute(
                        insert_query,
                        (
                            measurement["city"],
                            measured_at,
                            measurement["temperature_2m"],
                            measurement["relative_humidity_2m"],
                            measurement["precipitation"],
                            measurement["wind_speed_10m"],
                            measurement["pressure_msl"],
                        ),
                    )

                    inserted_count += cursor.rowcount

    return inserted_count, rejected_count

def upsert_stream_measurement(
    measurement: dict,
) -> tuple[int, dict]:
    """
    Insère ou complète une mesure issue de Kafka.

    Retourne :
        - le nombre de lignes insérées ou complétées ;
        - la mesure réellement conservée dans PostgreSQL.
    """

    measured_at = datetime.fromisoformat(
        measurement["measured_at"]
    )

    if measured_at.tzinfo is None:

        measured_at = measured_at.replace(
            tzinfo=timezone.utc
        )

    else:

        measured_at = measured_at.astimezone(
            timezone.utc
        )

    upsert_query = """
        INSERT INTO weather_measurements (
            city,
            measured_at,
            temperature_2m,
            relative_humidity_2m,
            precipitation,
            wind_speed_10m,
            pressure_msl
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s)

        ON CONFLICT (city, measured_at)
        DO UPDATE SET

            temperature_2m = COALESCE(
                weather_measurements.temperature_2m,
                EXCLUDED.temperature_2m
            ),

            relative_humidity_2m = COALESCE(
                weather_measurements.relative_humidity_2m,
                EXCLUDED.relative_humidity_2m
            ),

            precipitation = COALESCE(
                weather_measurements.precipitation,
                EXCLUDED.precipitation
            ),

            wind_speed_10m = COALESCE(
                weather_measurements.wind_speed_10m,
                EXCLUDED.wind_speed_10m
            ),

            pressure_msl = COALESCE(
                weather_measurements.pressure_msl,
                EXCLUDED.pressure_msl
            )

        WHERE
            (
                weather_measurements.temperature_2m IS NULL
                AND EXCLUDED.temperature_2m IS NOT NULL
            )
            OR (
                weather_measurements.relative_humidity_2m IS NULL
                AND EXCLUDED.relative_humidity_2m IS NOT NULL
            )
            OR (
                weather_measurements.precipitation IS NULL
                AND EXCLUDED.precipitation IS NOT NULL
            )
            OR (
                weather_measurements.wind_speed_10m IS NULL
                AND EXCLUDED.wind_speed_10m IS NOT NULL
            )
            OR (
                weather_measurements.pressure_msl IS NULL
                AND EXCLUDED.pressure_msl IS NOT NULL
            );
    """

    select_query = """
        SELECT
            city,
            measured_at,
            temperature_2m,
            relative_humidity_2m,
            precipitation,
            wind_speed_10m,
            pressure_msl

        FROM weather_measurements

        WHERE city = %s
          AND measured_at = %s;
    """

    with get_connection() as connection:

        with connection.cursor() as cursor:

            cursor.execute(
                upsert_query,
                (
                    measurement["city"],
                    measured_at,
                    measurement["temperature_2m"],
                    measurement["relative_humidity_2m"],
                    measurement["precipitation"],
                    measurement["wind_speed_10m"],
                    measurement["pressure_msl"],
                ),
            )

            modified_count = cursor.rowcount

            # Récupérer les valeurs réellement enregistrées.
            cursor.execute(
                select_query,
                (
                    measurement["city"],
                    measured_at,
                ),
            )

            row = cursor.fetchone()

            if row is None:

                raise RuntimeError(
                    "Mesure introuvable après UPSERT."
                )

            stored_measurement = {
                "city": row[0],
                "measured_at": row[1].astimezone(
                    timezone.utc
                ).isoformat(),
                "temperature_2m": row[2],
                "relative_humidity_2m": row[3],
                "precipitation": row[4],
                "wind_speed_10m": row[5],
                "pressure_msl": row[6],
            }

    return modified_count, stored_measurement

def get_last_batch_timestamp(city: str):
    """Récupère la dernière date traitée par le batch historique."""

    query = """
        SELECT last_measured_at
        FROM weather_batch_state
        WHERE city = %s;
    """

    with get_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(query, (city,))
            result = cursor.fetchone()

    if result is None:
        return None

    return result[0]

def update_batch_timestamp(city: str, measured_at: datetime):
    """Enregistre la progression du batch historique."""

    if measured_at.tzinfo is None:
        measured_at = measured_at.replace(tzinfo=timezone.utc)
    else:
        measured_at = measured_at.astimezone(timezone.utc)

    query = """
        INSERT INTO weather_batch_state (
            city,
            last_measured_at,
            updated_at
        )
        VALUES (%s, %s, NOW())
        ON CONFLICT (city)
        DO UPDATE SET
            last_measured_at = EXCLUDED.last_measured_at,
            updated_at = NOW()
        WHERE EXCLUDED.last_measured_at >
              weather_batch_state.last_measured_at;
    """

    with get_connection() as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                query,
                (city, measured_at),
            )
            
if __name__ == "__main__":

    from src.ingestion.api_client import fetch_current_weather

    weather_data = fetch_current_weather()

    insert_weather(weather_data)
