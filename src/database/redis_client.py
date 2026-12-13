
"""Connexion et opérations Redis pour les données météo."""

from datetime import datetime, timezone

import redis
from redis.exceptions import WatchError

from src.config.settings import settings


MAX_REDIS_ATTEMPTS = 5


def get_redis_client():
    """Crée une connexion à Redis."""

    return redis.Redis(
        host=settings.redis_host,
        port=settings.redis_port,
        db=0,
        decode_responses=True,
    )


def normalize_timestamp(timestamp: str) -> datetime:
    """Convertit une date ISO en datetime UTC."""

    measured_at = datetime.fromisoformat(timestamp)

    if measured_at.tzinfo is None:

        measured_at = measured_at.replace(
            tzinfo=timezone.utc
        )

    else:

        measured_at = measured_at.astimezone(
            timezone.utc
        )

    return measured_at


def save_latest_measurement(measurement: dict) -> bool:
    """
    Enregistre la dernière mesure météo dans Redis.

    La mesure doit correspondre aux valeurs conservées
    dans PostgreSQL.

    Retourne :
        True : hash créé ou modifié.
        False : mesure ancienne ou déjà présente.
    """

    client = get_redis_client()

    measured_at = normalize_timestamp(
        measurement["measured_at"]
    )

    key = f"weather:{measurement['city']}:latest"

    values = {
        "city": measurement["city"],
        "measured_at": measured_at.isoformat(),
        "temperature_2m": measurement.get(
            "temperature_2m"
        ),
        "relative_humidity_2m": measurement.get(
            "relative_humidity_2m"
        ),
        "precipitation": measurement.get(
            "precipitation"
        ),
        "wind_speed_10m": measurement.get(
            "wind_speed_10m"
        ),
        "pressure_msl": measurement.get(
            "pressure_msl"
        ),
    }

    # Redis stocke les valeurs sous forme de chaînes.
    values = {
        field: "" if value is None else str(value)
        for field, value in values.items()
    }

    for attempt in range(1, MAX_REDIS_ATTEMPTS + 1):

        try:

            with client.pipeline() as pipe:

                # Surveiller la clé avant sa lecture.
                pipe.watch(key)

                existing = pipe.hgetall(key)

                if existing:

                    existing_timestamp = existing.get(
                        "measured_at"
                    )

                    if existing_timestamp:

                        existing_date = normalize_timestamp(
                            existing_timestamp
                        )

                        # Ne jamais remplacer une mesure
                        # récente par une mesure ancienne.
                        if measured_at < existing_date:

                            pipe.unwatch()

                            print(
                                "Mesure Redis plus ancienne : "
                                "mise à jour ignorée."
                            )

                            return False

                        # Même date et mêmes valeurs :
                        # aucune modification nécessaire.
                        if (
                            measured_at == existing_date
                            and existing == values
                        ):

                            pipe.unwatch()

                            print(
                                "Mesure Redis déjà présente."
                            )

                            return False

                # Début de la transaction.
                pipe.multi()

                pipe.hset(
                    key,
                    mapping=values,
                )

                # Exécution atomique de la transaction.
                pipe.execute()

                print(
                    "Dernière mesure enregistrée dans Redis : "
                    f"{key}"
                )

                return True

        except WatchError:

            print(
                "Modification concurrente Redis | "
                f"Tentative {attempt}/{MAX_REDIS_ATTEMPTS}"
            )

            if attempt == MAX_REDIS_ATTEMPTS:

                raise

    raise RuntimeError(
        "Impossible de mettre à jour Redis."
    )


def get_latest_measurement(city: str):
    """Récupère la dernière mesure météo d'une ville."""

    client = get_redis_client()

    key = f"weather:{city}:latest"

    measurement = client.hgetall(key)

    if not measurement:

        return None

    return measurement


def test_redis_connection():
    """Vérifie que Redis est accessible."""

    client = get_redis_client()

    if client.ping():

        print("Connexion à Redis réussie !")


if __name__ == "__main__":

    test_redis_connection()
