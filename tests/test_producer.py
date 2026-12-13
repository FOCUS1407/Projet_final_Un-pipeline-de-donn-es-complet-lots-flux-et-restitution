
"""Tests unitaires du producteur Kafka."""

import json
from unittest.mock import patch, MagicMock, call

import requests

from src.streaming import producer


WEATHER_DATA = {
    "current": {
        "time": "2026-12-08T13:15",
        "temperature_2m": 4.4,
        "relative_humidity_2m": 75,
        "precipitation": 0.0,
        "wind_speed_10m": 10.8,
        "pressure_msl": 1034.6,
    }
}


MEASUREMENT = {
    "city": producer.settings.city,
    "measured_at": "2026-12-08T13:15",
    "temperature_2m": 4.4,
    "relative_humidity_2m": 75,
    "precipitation": 0.0,
    "wind_speed_10m": 10.8,
    "pressure_msl": 1034.6,
}


# =========================================
# TEST 1 : PUBLICATION KAFKA
# =========================================

def test_publish_measurement():

    mock_producer = MagicMock()

    metadata = MagicMock()
    metadata.partition = 2
    metadata.offset = 100

    mock_producer.send.return_value.get.return_value = (
        metadata
    )

    producer.publish_measurement(
        mock_producer,
        MEASUREMENT,
    )

    mock_producer.send.assert_called_once_with(
        producer.settings.kafka_topic,
        key=MEASUREMENT["city"],
        value=MEASUREMENT,
    )

    mock_producer.send.return_value.get.assert_called_once_with(
        timeout=10
    )


# =========================================
# TEST 2 : TRANSFORMATION DES DONNEES
# =========================================

def test_publish_weather():

    mock_producer = MagicMock()

    with patch.object(
        producer,
        "publish_measurement",
    ) as mock_publish:

        producer.publish_weather(
            mock_producer,
            WEATHER_DATA,
        )

        mock_publish.assert_called_once_with(
            mock_producer,
            MEASUREMENT,
        )


# =========================================
# TEST 3 : REPRISE APRES ECHEC HTTP
# =========================================

def test_producer_recovers_after_api_failure():

    mock_producer = MagicMock()

    with (
        patch.object(
            producer,
            "create_producer",
            return_value=mock_producer,
        ),
        patch.object(
            producer,
            "fetch_current_weather",
            side_effect=[
                requests.exceptions.HTTPError(
                    "Échec HTTP après quatre tentatives"
                ),
                WEATHER_DATA,
            ],
        ) as mock_fetch,
        patch.object(
            producer,
            "publish_weather",
        ) as mock_publish,
        patch.object(
            producer.time,
            "sleep",
            side_effect=[
                None,
                KeyboardInterrupt(),
            ],
        ) as mock_sleep,
    ):

        producer.run_producer()

        assert mock_fetch.call_count == 2

        # Une seule publication :
        # celle du deuxième cycle réussi.
        mock_publish.assert_called_once_with(
            mock_producer,
            WEATHER_DATA,
        )

        assert mock_sleep.call_args_list == [
            call(producer.settings.poll_interval_seconds),
            call(producer.settings.poll_interval_seconds),
        ]

        # Vérifier la fermeture propre du producteur.
        mock_producer.flush.assert_called_once()
        mock_producer.close.assert_called_once()


# =========================================
# TEST 4 : SIMULATION SANS APPEL API
# =========================================

def test_simulation_without_api(tmp_path):

    history_file = tmp_path / "weather_history.jsonl"

    measurements = [
        MEASUREMENT,
        {
            **MEASUREMENT,
            "measured_at": "2026-12-08T14:00",
        },
        {
            **MEASUREMENT,
            "measured_at": "2026-12-08T15:00",
        },
    ]

    with history_file.open(
        "w",
        encoding="utf-8",
    ) as file:

        for measurement in measurements:

            file.write(
                json.dumps(measurement) + "\n"
            )

    mock_producer = MagicMock()

    with (
        patch.object(
            producer,
            "create_producer",
            return_value=mock_producer,
        ),
        patch.object(
            producer,
            "publish_measurement",
        ) as mock_publish,
        patch.object(
            producer,
            "fetch_current_weather",
            side_effect=AssertionError(
                "Appel API interdit en simulation"
            ),
        ) as mock_fetch,
        patch.object(
            producer.time,
            "sleep",
        ) as mock_sleep,
    ):

        producer.run_simulation(
            history_file,
            limit=2,
        )

        assert mock_publish.call_args_list == [
            call(mock_producer, measurements[0]),
            call(mock_producer, measurements[1]),
        ]

        mock_fetch.assert_not_called()
        mock_sleep.assert_not_called()

        mock_producer.flush.assert_called_once()
        mock_producer.close.assert_called_once()
