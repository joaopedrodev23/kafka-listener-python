import logging

from app.config import Settings
from app.consumer import KafkaConsumerService


def configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )


def main() -> None:
    configure_logging()
    settings = Settings.from_env()
    service = KafkaConsumerService(settings)
    service.start()


if __name__ == "__main__":
    main()
