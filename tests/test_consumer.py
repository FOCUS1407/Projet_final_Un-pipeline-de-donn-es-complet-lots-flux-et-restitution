
"""Tests unitaires du consommateur Kafka."""

import json

from types import SimpleNamespace
from unittest.mock import MagicMock, patch, call

import pytest

from kafka.structs import TopicPartition, OffsetAndMetadata

from src.streaming import consumer


MEASUREMENT = {
    "city": "Lille",
    "measured_at": "2026-12-08T13:15",
    "temperature_2m": 4.4,
    "relative_humidity_2m": 75,
    "precipitation": 0.0,
    "wind_speed_10m": 10.8,
    "pressure_msl": 1034.6,
}


STORED_MEASUREMENT = {
    **MEASUREMENT,
    "measured_at": "2026-12-08T13:15:00+00:00",
}


def make_message(
    value,
    offset=100,
    partition=2,
    key=b"Lille",
):
    """Construit un faux message Kafka."""

    return SimpleNamespace(
        topic=consumer.settings.kafka_topic,
        partition=partition,
        offset=offset,
        key=key,
        value=value,
    )


def make_valid_message(offset=100):
    """Construit un message météo valide."""

    return make_message(
        json.dumps(MEASUREMENT).encode("utf-8"),
        offset=offset,
    )


# =========================================
# TEST 1 : CONFIGURATION DU CONSOMMATEUR
# =========================================

def test_create_consumer():

    with patch.object(
        consumer,
        "KafkaConsumer",
    ) as mock_constructor:

        consumer.create_consumer()

        mock_constructor.assert_called_once_with(
            consumer.settings.kafka_topic,
            bootstrap_servers=(
                consumer.settings.kafka_bootstrap_servers
            ),
            group_id="weather-consumer-group",
            enable_auto_commit=False,
            auto_offset_reset="earliest",
        )


# =========================================
# TEST 2 : PUBLICATION D'UN REJET
# =========================================

def test_send_rejection():

    rejection_producer = MagicMock()

    consumer.send_rejection(
        rejection_producer,
        "message invalide",
        "JSON invalide",
        "Lille",
    )

    rejection_producer.send.assert_called_once_with(
        consumer.settings.kafka_reject_topic,
        key="Lille",
        value={
            "raw_message": "message invalide",
            "rejection_reason": "JSON invalide",
        },
    )

    rejection_producer.send.return_value.get.assert_called_once_with(
        timeout=10
    )


# =========================================
# TEST 3 : COMMIT EXPLICITE
# =========================================

def test_commit_message():

    mock_consumer = MagicMock()

    message = make_valid_message(offset=100)

    consumer.commit_message(
        mock_consumer,
        message,
    )

    mock_consumer.commit.assert_called_once_with(
        offsets={
            TopicPartition(
                consumer.settings.kafka_topic,
                2,
            ): OffsetAndMetadata(
                101,
                "",
                -1,
            )
        }
    )


# =========================================
# TEST 4 : MESSAGE VALIDE
# =========================================

def test_process_valid_message():

    rejection_producer = MagicMock()

    with (
        patch.object(
            consumer,
            "upsert_stream_measurement",
            return_value=(1, STORED_MEASUREMENT),
        ) as mock_postgres,
        patch.object(
            consumer,
            "save_latest_measurement",
        ) as mock_redis,
    ):

        consumer.process_message(
            rejection_producer,
            make_valid_message(),
        )

        mock_postgres.assert_called_once_with(
            MEASUREMENT
        )

        mock_redis.assert_called_once_with(
            STORED_MEASUREMENT
        )

        rejection_producer.send.assert_not_called()


# =========================================
# TEST 5 : POSTGRESQL SOURCE DE VERITE
# =========================================

def test_redis_uses_postgres_values():

    rejection_producer = MagicMock()

    conflicting_measurement = {
        **MEASUREMENT,
        "temperature_2m": 99.0,
    }

    message = make_message(
        json.dumps(
            conflicting_measurement
        ).encode("utf-8")
    )

    with (
        patch.object(
            consumer,
            "upsert_stream_measurement",
            return_value=(0, STORED_MEASUREMENT),
        ) as mock_postgres,
        patch.object(
            consumer,
            "save_latest_measurement",
        ) as mock_redis,
    ):

        consumer.process_message(
            rejection_producer,
            message,
        )

        mock_postgres.assert_called_once_with(
            conflicting_measurement
        )

        mock_redis.assert_called_once_with(
            STORED_MEASUREMENT
        )

        rejection_producer.send.assert_not_called()


# =========================================
# TESTS 6 A 15 : MESSAGES INVALIDES
# =========================================

@pytest.mark.parametrize(
    "raw_value, expected_reason",
    [
        (
            None,
            "Message Kafka vide",
        ),
        (
            b"\xff\xfe",
            "Encodage UTF-8 invalide",
        ),
        (
            b"{invalid json",
            "JSON invalide",
        ),
        (
            b"[]",
            "objet JSON",
        ),
        (
            json.dumps({
                key: value
                for key, value in MEASUREMENT.items()
                if key != "temperature_2m"
            }).encode("utf-8"),
            "Champ manquant",
        ),
        (
            json.dumps({
                **MEASUREMENT,
                "relative_humidity_2m": 150,
            }).encode("utf-8"),
            "Humidité hors limites",
        ),
        (
            json.dumps({
                **MEASUREMENT,
                "precipitation": -5,
            }).encode("utf-8"),
            "Précipitations négatives",
        ),
        (
            json.dumps({
                **MEASUREMENT,
                "measured_at": "date-invalide",
            }).encode("utf-8"),
            "Date",
        ),
        (
            json.dumps({
                **MEASUREMENT,
                "city": "Lille\x00",
            }).encode("utf-8"),
            "caractère nul",
        ),
        (
            json.dumps({
                **MEASUREMENT,
                "city": "Lille\ud800",
            }).encode("utf-8"),
            "incompatible avec UTF-8",
        ),
    ],
)
def test_invalid_messages(
    raw_value,
    expected_reason,
):

    rejection_producer = MagicMock()

    message = make_message(raw_value)

    with (
        patch.object(
            consumer,
            "upsert_stream_measurement",
        ) as mock_postgres,
        patch.object(
            consumer,
            "save_latest_measurement",
        ) as mock_redis,
    ):

        consumer.process_message(
            rejection_producer,
            message,
        )

        mock_postgres.assert_not_called()
        mock_redis.assert_not_called()

        rejection_producer.send.assert_called_once()

        arguments = (
            rejection_producer.send.call_args
        )

        assert arguments.args[0] == (
            consumer.settings.kafka_reject_topic
        )

        assert arguments.kwargs["key"] == "Lille"

        rejection = arguments.kwargs["value"]

        assert expected_reason in (
            rejection["rejection_reason"]
        )

        rejection_producer.send.return_value.get.assert_called_once_with(
            timeout=10
        )


# =========================================
# TEST 16 : ORDRE DES OPERATIONS
# =========================================

def test_processing_order():

    mock_consumer = MagicMock()
    rejection_producer = MagicMock()

    mock_consumer.__iter__.return_value = iter([
        make_valid_message()
    ])

    operations = MagicMock()

    operations.postgres.return_value = (
        1,
        STORED_MEASUREMENT,
    )

    operations.redis.return_value = True

    mock_consumer.commit.side_effect = (
        operations.commit
    )

    with (
        patch.object(
            consumer,
            "create_consumer",
            return_value=mock_consumer,
        ),
        patch.object(
            consumer,
            "create_rejection_producer",
            return_value=rejection_producer,
        ),
        patch.object(
            consumer,
            "upsert_stream_measurement",
            side_effect=operations.postgres,
        ),
        patch.object(
            consumer,
            "save_latest_measurement",
            side_effect=operations.redis,
        ),
    ):

        consumer.run_consumer()

    assert operations.mock_calls == [
        call.postgres(MEASUREMENT),
        call.redis(STORED_MEASUREMENT),
        call.commit(
            offsets={
                TopicPartition(
                    consumer.settings.kafka_topic,
                    2,
                ): OffsetAndMetadata(
                    101,
                    "",
                    -1,
                )
            }
        ),
    ]

    mock_consumer.close.assert_called_once_with(
        autocommit=False
    )


# =========================================
# TEST 17 : PANNE POSTGRESQL
# =========================================

def test_postgres_failure_no_commit():

    mock_consumer = MagicMock()
    rejection_producer = MagicMock()

    mock_consumer.__iter__.return_value = iter([
        make_valid_message(),
        make_valid_message(offset=101),
    ])

    with (
        patch.object(
            consumer,
            "create_consumer",
            return_value=mock_consumer,
        ),
        patch.object(
            consumer,
            "create_rejection_producer",
            return_value=rejection_producer,
        ),
        patch.object(
            consumer,
            "upsert_stream_measurement",
            side_effect=RuntimeError(
                "PostgreSQL indisponible"
            ),
        ) as mock_postgres,
        patch.object(
            consumer,
            "save_latest_measurement",
        ) as mock_redis,
    ):

        with pytest.raises(
            RuntimeError,
            match="PostgreSQL indisponible",
        ):

            consumer.run_consumer()

        mock_postgres.assert_called_once()
        mock_redis.assert_not_called()
        mock_consumer.commit.assert_not_called()

        rejection_producer.send.assert_not_called()

        mock_consumer.close.assert_called_once_with(
            autocommit=False
        )


# =========================================
# TEST 18 : PANNE REDIS
# =========================================

def test_redis_failure_no_commit():

    mock_consumer = MagicMock()
    rejection_producer = MagicMock()

    mock_consumer.__iter__.return_value = iter([
        make_valid_message(),
        make_valid_message(offset=101),
    ])

    with (
        patch.object(
            consumer,
            "create_consumer",
            return_value=mock_consumer,
        ),
        patch.object(
            consumer,
            "create_rejection_producer",
            return_value=rejection_producer,
        ),
        patch.object(
            consumer,
            "upsert_stream_measurement",
            return_value=(1, STORED_MEASUREMENT),
        ) as mock_postgres,
        patch.object(
            consumer,
            "save_latest_measurement",
            side_effect=RuntimeError(
                "Redis indisponible"
            ),
        ) as mock_redis,
    ):

        with pytest.raises(
            RuntimeError,
            match="Redis indisponible",
        ):

            consumer.run_consumer()

        mock_postgres.assert_called_once_with(
            MEASUREMENT
        )

        mock_redis.assert_called_once_with(
            STORED_MEASUREMENT
        )

        mock_consumer.commit.assert_not_called()

        rejection_producer.send.assert_not_called()

        mock_consumer.close.assert_called_once_with(
            autocommit=False
        )


# =========================================
# TEST 19 : ECHEC DE PUBLICATION DU REJET
# =========================================

def test_rejection_failure_no_commit():

    mock_consumer = MagicMock()
    rejection_producer = MagicMock()

    mock_consumer.__iter__.return_value = iter([
        make_message(b"{invalid json")
    ])

    rejection_producer.send.return_value.get.side_effect = (
        RuntimeError("Publication du rejet impossible")
    )

    with (
        patch.object(
            consumer,
            "create_consumer",
            return_value=mock_consumer,
        ),
        patch.object(
            consumer,
            "create_rejection_producer",
            return_value=rejection_producer,
        ),
        patch.object(
            consumer,
            "upsert_stream_measurement",
        ) as mock_postgres,
        patch.object(
            consumer,
            "save_latest_measurement",
        ) as mock_redis,
    ):

        with pytest.raises(
            RuntimeError,
            match="Publication du rejet impossible",
        ):

            consumer.run_consumer()

        rejection_producer.send.assert_called_once()

        mock_postgres.assert_not_called()
        mock_redis.assert_not_called()
        mock_consumer.commit.assert_not_called()


# =========================================
# TEST 20 : CONTINUITE APRES UN REJET
# =========================================

def test_consumer_continues_after_rejection():

    mock_consumer = MagicMock()
    rejection_producer = MagicMock()

    mock_consumer.__iter__.return_value = iter([
        make_message(
            b"{invalid json",
            offset=100,
        ),
        make_valid_message(offset=101),
    ])

    operations = MagicMock()

    operations.postgres.return_value = (
        1,
        STORED_MEASUREMENT,
    )

    rejection_producer.send.return_value.get.side_effect = (
        operations.rejection_ack
    )

    mock_consumer.commit.side_effect = (
        operations.commit
    )

    with (
        patch.object(
            consumer,
            "create_consumer",
            return_value=mock_consumer,
        ),
        patch.object(
            consumer,
            "create_rejection_producer",
            return_value=rejection_producer,
        ),
        patch.object(
            consumer,
            "upsert_stream_measurement",
            side_effect=operations.postgres,
        ),
        patch.object(
            consumer,
            "save_latest_measurement",
            side_effect=operations.redis,
        ),
    ):

        consumer.run_consumer()

    partition = TopicPartition(
        consumer.settings.kafka_topic,
        2,
    )

    assert operations.mock_calls == [
        call.rejection_ack(timeout=10),
        call.commit(
            offsets={
                partition: OffsetAndMetadata(
                    101, "", -1
                )
            }
        ),
        call.postgres(MEASUREMENT),
        call.redis(STORED_MEASUREMENT),
        call.commit(
            offsets={
                partition: OffsetAndMetadata(
                    102, "", -1
                )
            }
        ),
    ]

    rejection_producer.send.assert_called_once()


# =========================================
# TEST 21 : ECHEC DU COMMIT KAFKA
# =========================================

def test_commit_failure():

    mock_consumer = MagicMock()
    rejection_producer = MagicMock()

    mock_consumer.__iter__.return_value = iter([
        make_valid_message(),
        make_valid_message(offset=101),
    ])

    mock_consumer.commit.side_effect = RuntimeError(
        "Commit Kafka impossible"
    )

    with (
        patch.object(
            consumer,
            "create_consumer",
            return_value=mock_consumer,
        ),
        patch.object(
            consumer,
            "create_rejection_producer",
            return_value=rejection_producer,
        ),
        patch.object(
            consumer,
            "upsert_stream_measurement",
            return_value=(1, STORED_MEASUREMENT),
        ) as mock_postgres,
        patch.object(
            consumer,
            "save_latest_measurement",
        ) as mock_redis,
    ):

        with pytest.raises(
            RuntimeError,
            match="Commit Kafka impossible",
        ):

            consumer.run_consumer()

        mock_postgres.assert_called_once()
        mock_redis.assert_called_once()

        mock_consumer.commit.assert_called_once()

        mock_consumer.close.assert_called_once_with(
            autocommit=False
        )


# =========================================
# TEST 22 : ARRET PROPRE
# =========================================

def test_graceful_shutdown():

    mock_consumer = MagicMock()
    rejection_producer = MagicMock()

    mock_consumer.__iter__.side_effect = (
        KeyboardInterrupt()
    )

    with (
        patch.object(
            consumer,
            "create_consumer",
            return_value=mock_consumer,
        ),
        patch.object(
            consumer,
            "create_rejection_producer",
            return_value=rejection_producer,
        ),
    ):

        consumer.run_consumer()

    mock_consumer.commit.assert_not_called()

    mock_consumer.close.assert_called_once_with(
        autocommit=False
    )

    rejection_producer.flush.assert_called_once()

    rejection_producer.close.assert_called_once()
