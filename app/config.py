import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap_servers: str
    kafka_api_key: str
    kafka_api_secret: str
    kafka_topic: str
    kafka_group_id: str
    auto_offset_reset: str = "earliest"

    @staticmethod
    def from_env() -> "Settings":
        return Settings(
            kafka_bootstrap_servers=_required_env("KAFKA_BOOTSTRAP_SERVERS"),
            kafka_api_key=_required_env("KAFKA_API_KEY"),
            kafka_api_secret=_required_env("KAFKA_API_SECRET"),
            kafka_topic=_required_env("KAFKA_TOPIC"),
            kafka_group_id=_required_env("KAFKA_GROUP_ID"),
            auto_offset_reset=os.getenv("AUTO_OFFSET_RESET", "earliest"),
        )


def _required_env(name: str) -> str:
    value = os.getenv(name)
    if value is None or value.strip() == "":
        raise ValueError(f"Missing required environment variable: {name}")
    return value
