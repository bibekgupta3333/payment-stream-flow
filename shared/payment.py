"""The wire contract used by both HTTP and dataset replay."""

import os
from datetime import timedelta
from typing import Literal

from confluent_kafka import Producer
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator


class Payment(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    id: str = Field(pattern=r"^[A-Za-z0-9_-]{1,80}$")
    amountCents: int = Field(strict=True, gt=0, le=2**63 - 1)
    currency: Literal["USD"]
    status: Literal["SETTLED", "DECLINED"]
    eventTime: AwareDatetime
    op: Literal["UPSERT", "DELETE"]

    @field_validator("eventTime")
    @classmethod
    def require_utc(cls, value):
        if value.utcoffset() != timedelta(0):
            raise ValueError("Use UTC timestamps")
        return value


class Publisher:
    def __init__(self):
        brokers = os.getenv("KAFKA_BOOTSTRAP_SERVERS")
        self.producer = None
        if brokers:
            protocol = os.getenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")
            config = {
                "bootstrap.servers": brokers,
                "security.protocol": protocol,
                "enable.idempotence": True,
                "message.timeout.ms": 5000,
            }
            if protocol == "SASL_SSL":
                config.update(
                    {
                        "sasl.mechanism": "SCRAM-SHA-512",
                        "sasl.username": os.environ["KAFKA_USERNAME"],
                        "sasl.password": os.environ["KAFKA_PASSWORD"],
                    }
                )
            self.producer = Producer(config)

    def send(self, payment: Payment) -> str:
        if self.producer is None:
            return "local"

        # Wait for this message's delivery report before issuing a receipt.
        reports = []
        self.producer.produce(
            "payments",
            key=payment.id,
            value=payment.model_dump_json(),
            on_delivery=lambda error, message: reports.append(error),
        )
        self.producer.flush(6)
        if not reports or reports[0] is not None:
            raise RuntimeError("Kafka delivery unconfirmed")
        return "kafka"
