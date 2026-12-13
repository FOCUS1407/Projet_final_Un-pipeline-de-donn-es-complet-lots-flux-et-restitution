
"""Configuration générale du pipeline météorologique."""

import os
from dataclasses import dataclass
from dotenv import load_dotenv

load_dotenv()


@dataclass(frozen=True)
class Settings:

    # Configuration géographique
    city: str = os.getenv("CITY", "Lille")
    country: str = os.getenv("COUNTRY", "France")
    latitude: float = float(os.getenv("LATITUDE", "50.6292"))
    longitude: float = float(os.getenv("LONGITUDE", "3.0573"))
    timezone: str = os.getenv("TIMEZONE", "Europe/Paris")

    # Configuration Open-Meteo
    forecast_url: str = os.getenv(
        "OPEN_METEO_FORECAST_URL",
        "https://api.open-meteo.com/v1/forecast",
    )

    archive_url: str = os.getenv(
        "OPEN_METEO_ARCHIVE_URL",
        "https://archive-api.open-meteo.com/v1/archive",
    )

    poll_interval_seconds: int = int(
        os.getenv("POLL_INTERVAL_SECONDS", "300")
    )

    # Configuration Kafka
    kafka_bootstrap_servers: str = os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        "localhost:9092",
    )

    kafka_topic: str = os.getenv(
        "KAFKA_TOPIC",
        "weather.measurements",
    )

    kafka_reject_topic: str = os.getenv(
        "KAFKA_REJECT_TOPIC",
        "weather.rejections",
    )

    # Configuration Redis
    redis_host: str = os.getenv("REDIS_HOST", "localhost")
    redis_port: int = int(os.getenv("REDIS_PORT", "6379"))

    # Configuration PostgreSQL
    postgres_host: str = os.getenv("POSTGRES_HOST", "localhost")
    postgres_port: int = int(os.getenv("POSTGRES_PORT", "5432"))
    postgres_db: str = os.getenv("POSTGRES_DB", "weather")
    postgres_user: str = os.getenv("POSTGRES_USER", "weather_user")
    postgres_password: str = os.getenv(
        "POSTGRES_PASSWORD",
        "change_me",
    )


settings = Settings()
