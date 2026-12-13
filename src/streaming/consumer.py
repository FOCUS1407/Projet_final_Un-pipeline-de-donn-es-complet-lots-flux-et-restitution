
"""Consommateur Kafka : traitement fiable des mesures météo."""

import json

from kafka import KafkaConsumer, KafkaProducer
from kafka.structs import TopicPartition, OffsetAndMetadata

from src.config.settings import settings

from src.database.postgres import (
    upsert_stream_measurement,
)

from src.database.redis_client import (
    save_latest_measurement,
)

from src.ingestion.validation import (
    validate_measurement,
)


def create_consumer():
    """Crée le consommateur Kafka."""

    return KafkaConsumer(
        settings.kafka_topic,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        group_id="weather-consumer-group",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )


def create_rejection_producer():
    """Crée le producteur destiné aux messages rejetés."""

    return KafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        value_serializer=lambda value: json.dumps(
            value,
            ensure_ascii=True,
        ).encode("utf-8"),
        key_serializer=lambda key: key.encode("utf-8"),
        acks="all",
        retries=5,
    )


def send_rejection(
    producer,
    raw_value,
    reason: str,
    key: str,
):
    """Publie un message invalide dans le topic des rejets."""

    rejection = {
        "raw_message": raw_value,
        "rejection_reason": reason,
    }

    future = producer.send(
        settings.kafka_reject_topic,
        key=key,
        value=rejection,
    )

    # Attendre la confirmation de publication.
    future.get(timeout=10)

    print(f"Message rejeté : {reason}")


def commit_message(consumer, message):
    """Confirme uniquement l'offset du message traité."""

    partition = TopicPartition(
        message.topic,
        message.partition,
    )

    offset = OffsetAndMetadata(
        message.offset + 1,
        "",
        -1,
    )

    consumer.commit(
        offsets={
            partition: offset,
        }
    )

    print(
        f"Offset confirmé : {message.offset + 1} "
        f"| Partition : {message.partition}"
    )


def process_message(rejection_producer, message):
    """
    Traite un message Kafka.

    Les messages invalides sont envoyés en rejet.
    Les erreurs techniques sont transmises à l'appelant.
    """

    key = (
        message.key.decode(
            "utf-8",
            errors="replace",
        )
        if message.key
        else settings.city
    )

    # =====================================
    # 1. VERIFIER LE CONTENU DU MESSAGE
    # =====================================

    if message.value is None:

        send_rejection(
            rejection_producer,
            None,
            "Message Kafka vide (null)",
            key,
        )

        return

    # =====================================
    # 2. DECODER LE MESSAGE UTF-8
    # =====================================

    try:

        raw_value = message.value.decode("utf-8")

    except UnicodeDecodeError:

        send_rejection(
            rejection_producer,
            {
                "encoding": "hex",
                "value": message.value.hex(),
            },
            "Encodage UTF-8 invalide",
            key,
        )

        return

    # =====================================
    # 3. DECODER LE JSON
    # =====================================

    try:

        measurement = json.loads(raw_value)

    except (ValueError, RecursionError) as error:

        send_rejection(
            rejection_producer,
            raw_value,
            f"JSON invalide : {error}",
            key,
        )

        return

    # =====================================
    # 4. VALIDER LES DONNEES METEO
    # =====================================

    is_valid, reason = validate_measurement(
        measurement
    )

    if not is_valid:

        send_rejection(
            rejection_producer,
            raw_value,
            reason,
            key,
        )

        return

    # Vérifier la compatibilité du nom de ville
    # avec PostgreSQL et UTF-8.
    city = measurement["city"]

    try:

        city.encode("utf-8")

    except UnicodeEncodeError:

        send_rejection(
            rejection_producer,
            raw_value,
            "Nom de ville incompatible avec UTF-8",
            key,
        )

        return

    if "\x00" in city:

        send_rejection(
            rejection_producer,
            raw_value,
            "Nom de ville contenant un caractère nul",
            key,
        )

        return

    # =====================================
    # 5. ENREGISTRER DANS POSTGRESQL
    # =====================================

    modified, stored_measurement = (
        upsert_stream_measurement(
            measurement
        )
    )

    if modified:

        print(
            "Mesure insérée ou complétée dans PostgreSQL : "
            f"{stored_measurement['measured_at']}"
        )

    else:

        print(
            "Mesure PostgreSQL déjà présente : "
            f"{stored_measurement['measured_at']}"
        )

    # =====================================
    # 6. METTRE A JOUR REDIS
    # =====================================

    # Utiliser les valeurs réellement conservées
    # dans PostgreSQL, et non le message brut.
    save_latest_measurement(
        stored_measurement
    )


def run_consumer():
    """Lit, traite et confirme les messages Kafka."""

    consumer = create_consumer()

    rejection_producer = None

    try:

        rejection_producer = (
            create_rejection_producer()
        )

        print("Consommateur Kafka démarré.")

        print(
            f"Topic écouté : {settings.kafka_topic}"
        )

        for message in consumer:

            # Traiter complètement le message.
            process_message(
                rejection_producer,
                message,
            )

            # Confirmer uniquement après réussite.
            commit_message(
                consumer,
                message,
            )

    except KeyboardInterrupt:

        print("\nArrêt du consommateur.")

    except Exception as error:

        print(
            "Erreur technique pendant le traitement : "
            f"{error}"
        )

        print(
            "Arrêt du consommateur. "
            "Les messages non confirmés pourront être rejoués."
        )

        # Ne pas poursuivre après une erreur technique.
        raise

    finally:

        try:

            consumer.close(
                autocommit=False
            )

        finally:

            if rejection_producer is not None:

                try:

                    rejection_producer.flush()

                finally:

                    rejection_producer.close()


if __name__ == "__main__":

    run_consumer()
