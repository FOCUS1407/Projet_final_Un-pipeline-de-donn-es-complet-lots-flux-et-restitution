
"""Tests d'idempotence et de concurrence Redis."""

from uuid import uuid4
from unittest.mock import MagicMock, patch

from redis.exceptions import WatchError

from src.database import redis_client


def run_test():

    client = redis_client.get_redis_client()

    # Utiliser une ville de test unique.
    city = f"Lille_TEST_{uuid4().hex}"

    key = f"weather:{city}:latest"

    production_key = "weather:Lille:latest"

    # Sauvegarder l'état initial du hash permanent.
    production_before = client.hgetall(production_key)

    measurement = {
        "city": city,
        "measured_at": "2026-12-08T13:15",
        "temperature_2m": 4.4,
        "relative_humidity_2m": 75,
        "precipitation": 0.0,
        "wind_speed_10m": 10.8,
        "pressure_msl": None,
    }

    assert client.exists(key) == 0

    print(f"Clé de test isolée : {key}")

    try:

        # =====================================
        # TEST 1 : PREMIERE MESURE
        # =====================================

        result = redis_client.save_latest_measurement(
            measurement
        )

        assert result is True

        stored = redis_client.get_latest_measurement(
            city
        )

        assert stored["city"] == city
        assert stored["temperature_2m"] == "4.4"
        assert stored["pressure_msl"] == ""

        assert (
            stored["measured_at"]
            == "2026-12-08T13:15:00+00:00"
        )

        print(
            "Test 1 réussi : première mesure enregistrée."
        )

        # =====================================
        # TEST 2 : REJEU IDENTIQUE
        # =====================================

        result = redis_client.save_latest_measurement(
            measurement
        )

        assert result is False

        assert (
            redis_client.get_latest_measurement(city)
            == stored
        )

        print(
            "Test 2 réussi : doublon ignoré."
        )

        # =====================================
        # TEST 3 : COMPLEMENT DE PRESSION
        # =====================================

        completed = {
            **measurement,
            "pressure_msl": 1034.6,
        }

        result = redis_client.save_latest_measurement(
            completed
        )

        assert result is True

        stored = redis_client.get_latest_measurement(
            city
        )

        assert stored["pressure_msl"] == "1034.6"
        assert stored["temperature_2m"] == "4.4"

        assert (
            stored["measured_at"]
            == "2026-12-08T13:15:00+00:00"
        )

        print(
            "Test 3 réussi : pression complétée."
        )

        # =====================================
        # TEST 4 : NORMALISATION UTC
        # =====================================

        equivalent = {
            **completed,
            "measured_at": "2026-12-08T14:15:00+01:00",
        }

        result = redis_client.save_latest_measurement(
            equivalent
        )

        assert result is False

        assert (
            redis_client.get_latest_measurement(city)
            == stored
        )

        print(
            "Test 4 réussi : date équivalente en UTC."
        )

        # =====================================
        # TEST 5 : MESURE PLUS ANCIENNE
        # =====================================

        older = {
            **completed,
            "measured_at": "2026-12-08T12:00",
            "temperature_2m": 99.0,
        }

        result = redis_client.save_latest_measurement(
            older
        )

        assert result is False

        assert (
            redis_client.get_latest_measurement(city)
            == stored
        )

        print(
            "Test 5 réussi : ancienne mesure ignorée."
        )

        # =====================================
        # TEST 6 : MESURE PLUS RECENTE
        # =====================================

        newer = {
            **completed,
            "measured_at": "2026-12-08T13:30",
            "temperature_2m": 4.7,
            "pressure_msl": 1034.2,
        }

        result = redis_client.save_latest_measurement(
            newer
        )

        assert result is True

        stored = redis_client.get_latest_measurement(
            city
        )

        assert stored["temperature_2m"] == "4.7"
        assert stored["pressure_msl"] == "1034.2"

        assert (
            stored["measured_at"]
            == "2026-12-08T13:30:00+00:00"
        )

        print(
            "Test 6 réussi : mesure récente enregistrée."
        )

        # =====================================
        # TEST 7 : REJEU HISTORIQUE
        # =====================================

        result = redis_client.save_latest_measurement(
            completed
        )

        assert result is False

        assert (
            redis_client.get_latest_measurement(city)
            == stored
        )

        print(
            "Test 7 réussi : mesure récente protégée."
        )

        # =====================================
        # TEST 8 : CONFLIT PUIS REUSSITE
        # =====================================

        mock_client = MagicMock()

        mock_pipe = (
            mock_client.pipeline
            .return_value.__enter__.return_value
        )

        mock_pipe.hgetall.return_value = {}

        mock_pipe.execute.side_effect = [
            WatchError("Conflit simulé"),
            [1],
        ]

        with patch.object(
            redis_client,
            "get_redis_client",
            return_value=mock_client,
        ):

            result = (
                redis_client.save_latest_measurement(
                    measurement
                )
            )

            assert result is True

            assert mock_pipe.execute.call_count == 2
            assert mock_pipe.watch.call_count == 2
            assert mock_pipe.hgetall.call_count == 2

        print(
            "Test 8 réussi : reprise après conflit Redis."
        )

        # =====================================
        # TEST 9 : CONFLITS PERSISTANTS
        # =====================================

        mock_client = MagicMock()

        mock_pipe = (
            mock_client.pipeline
            .return_value.__enter__.return_value
        )

        mock_pipe.hgetall.return_value = {}

        mock_pipe.execute.side_effect = WatchError(
            "Conflit persistant simulé"
        )

        with patch.object(
            redis_client,
            "get_redis_client",
            return_value=mock_client,
        ):

            try:

                redis_client.save_latest_measurement(
                    measurement
                )

            except WatchError:

                assert (
                    mock_pipe.execute.call_count
                    == redis_client.MAX_REDIS_ATTEMPTS
                )

                print(
                    "Test 9 réussi : limite de tentatives respectée."
                )

            else:

                raise AssertionError(
                    "Une exception WatchError était attendue."
                )

    finally:

        # Supprimer uniquement la clé créée pour le test.
        client.delete(key)

        assert client.exists(key) == 0

        print("Clé de test supprimée.")

    # =====================================
    # VERIFICATION DES DONNEES PERMANENTES
    # =====================================

    production_after = client.hgetall(production_key)

    assert production_before == production_after

    print("Données permanentes de Lille inchangées.")

    print(
        "\nTous les tests d'idempotence Redis sont réussis !"
    )


if __name__ == "__main__":

    run_test()
