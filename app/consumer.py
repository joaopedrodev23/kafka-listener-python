import json
import logging

from confluent_kafka import Consumer, KafkaError, KafkaException, Message

from app.config import Settings


logger = logging.getLogger(__name__)


class KafkaConsumerService:
    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._consumer = Consumer(
            {
                "bootstrap.servers": settings.kafka_bootstrap_servers,
                "security.protocol": "SASL_SSL",
                "sasl.mechanisms": "PLAIN",
                "sasl.username": settings.kafka_api_key,
                "sasl.password": settings.kafka_api_secret,
                "group.id": settings.kafka_group_id,
                "enable.auto.commit": False,
                "auto.offset.reset": settings.auto_offset_reset,
                "session.timeout.ms": 45000,
            }
        )

    def start(self) -> None:
        logger.info("Starting Kafka consumer service")
        logger.info(
            "Connecting to Kafka cluster with bootstrap servers: %s",
            self._settings.kafka_bootstrap_servers,
        )
        self._consumer.subscribe([self._settings.kafka_topic])
        logger.info("Subscribed to topic: %s", self._settings.kafka_topic)

        try:
            while True:
                msg = self._consumer.poll(1.0)

                if msg is None:
                    continue

                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        logger.info(
                            "Reached end of partition %s [%s] at offset %s",
                            msg.topic(),
                            msg.partition(),
                            msg.offset(),
                        )
                        continue
                    raise KafkaException(msg.error())

                self._handle_message(msg)
                self._consumer.commit(message=msg, asynchronous=False)

        except KeyboardInterrupt:
            logger.info("KeyboardInterrupt received, shutting down consumer")
        except Exception:
            logger.exception("Unexpected error while consuming messages")
            raise
        finally:
            logger.info("Closing Kafka consumer")
            self._consumer.close()
            logger.info("Kafka consumer closed")

    def _handle_message(self, msg: Message) -> None:
        payload = msg.value()

        if payload is None:
            logger.warning(
                "Received message with empty payload (topic=%s, partition=%s, offset=%s)",
                msg.topic(),
                msg.partition(),
                msg.offset(),
            )
            return

        logger.info(
            "Message received (topic=%s, partition=%s, offset=%s)",
            msg.topic(),
            msg.partition(),
            msg.offset(),
        )
        process_message(payload)


def process_message(message: bytes) -> None:
    try:
        decoded = message.decode("utf-8")
    except UnicodeDecodeError:
        logger.warning("Failed to decode message as UTF-8")
        return

    try:
        parsed = json.loads(decoded)
        logger.info("Processed message content: %s", parsed)
    except json.JSONDecodeError:
        logger.warning("Failed to parse message as JSON. Raw content: %s", decoded)
