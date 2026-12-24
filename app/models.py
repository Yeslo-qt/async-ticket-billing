from __future__ import annotations

from datetime import datetime
from typing import Any, Final
from uuid import UUID

from sqlalchemy import (
    BigInteger,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    MetaData,
    SmallInteger,
    String,
    UniqueConstraint,
    Uuid,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

NAMING_CONVENTION: Final[dict[str, str]] = {
    "ix": "ix_%(table_name)s_%(column_0_N_name)s",
    "uq": "uq_%(table_name)s_%(column_0_N_name)s",
    "fk": "fk_%(table_name)s_%(column_0_N_name)s_%(referred_table_name)s",
    "pk": "pk_%(table_name)s",
}


class Base(DeclarativeBase):
    """Declarative base for all database models."""

    metadata = MetaData(naming_convention=NAMING_CONVENTION)


class Account(Base):
    """User balance. All monetary values are stored in minor units."""

    __tablename__ = "accounts"
    __table_args__ = (
        CheckConstraint("balance_minor >= 0", name="ck_accounts_balance_minor_non_negative"),
        CheckConstraint("version >= 0", name="ck_accounts_version_non_negative"),
    )

    user_id: Mapped[UUID] = mapped_column(Uuid, primary_key=True)
    balance_minor: Mapped[int] = mapped_column(BigInteger, nullable=False)
    version: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default=text("0"),
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )


class Event(Base):
    """Event with a capacity-limited inventory."""

    __tablename__ = "events"
    __table_args__ = (
        CheckConstraint("char_length(title) > 0", name="ck_events_title_not_empty"),
        CheckConstraint("price_minor > 0", name="ck_events_price_minor_positive"),
        CheckConstraint("capacity > 0", name="ck_events_capacity_positive"),
        CheckConstraint(
            "available >= 0 AND available <= capacity",
            name="ck_events_available_range",
        ),
        CheckConstraint("version >= 0", name="ck_events_version_non_negative"),
    )

    event_id: Mapped[UUID] = mapped_column(Uuid, primary_key=True)
    title: Mapped[str] = mapped_column(String(255), nullable=False)
    price_minor: Mapped[int] = mapped_column(BigInteger, nullable=False)
    capacity: Mapped[int] = mapped_column(Integer, nullable=False)
    available: Mapped[int] = mapped_column(Integer, nullable=False)
    version: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default=text("0"),
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )


class IdempotencyKey(Base):
    """Stored result of an idempotent reservation request.

    The user_id intentionally has no foreign key to accounts: a request for an
    unknown user must still be able to persist and replay a 402 response.
    """

    __tablename__ = "idempotency_keys"
    __table_args__ = (
        UniqueConstraint("user_id", "key", name="uq_idempotency_keys_user_id_key"),
        CheckConstraint("char_length(key) > 0", name="ck_idempotency_keys_key_not_empty"),
        CheckConstraint(
            "char_length(request_hash) = 64",
            name="ck_idempotency_keys_request_hash_length",
        ),
        CheckConstraint(
            "(response_status IS NULL) = (response_body IS NULL) "
            "AND (response_status IS NULL OR response_status IN (201, 402, 409))",
            name="ck_idempotency_keys_response_pair",
        ),
    )

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True)
    user_id: Mapped[UUID] = mapped_column(Uuid, nullable=False)
    key: Mapped[str] = mapped_column(String(255), nullable=False)
    request_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    response_status: Mapped[int | None] = mapped_column(SmallInteger, nullable=True)
    response_body: Mapped[dict[str, Any] | None] = mapped_column(JSONB, nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )


class Order(Base):
    """A paid order for a reserved event unit."""

    __tablename__ = "orders"
    __table_args__ = (
        UniqueConstraint("idempotency_key_id", name="uq_orders_idempotency_key_id"),
        CheckConstraint("amount_minor > 0", name="ck_orders_amount_minor_positive"),
        Index("ix_orders_event_id", "event_id"),
        Index("ix_orders_user_id", "user_id"),
    )

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True)
    user_id: Mapped[UUID] = mapped_column(
        Uuid,
        ForeignKey(
            "accounts.user_id",
            name="fk_orders_user_id_accounts",
            ondelete="RESTRICT",
        ),
        nullable=False,
    )
    event_id: Mapped[UUID] = mapped_column(
        Uuid,
        ForeignKey(
            "events.event_id",
            name="fk_orders_event_id_events",
            ondelete="RESTRICT",
        ),
        nullable=False,
    )
    idempotency_key_id: Mapped[UUID] = mapped_column(
        Uuid,
        ForeignKey(
            "idempotency_keys.id",
            name="fk_orders_idempotency_key_id_idempotency_keys",
            ondelete="RESTRICT",
        ),
        nullable=False,
    )
    amount_minor: Mapped[int] = mapped_column(BigInteger, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )


class OutboxEvent(Base):
    """Transactional outbox record to be published to RabbitMQ."""

    __tablename__ = "outbox_events"
    __table_args__ = (
        CheckConstraint("char_length(type) > 0", name="ck_outbox_events_type_not_empty"),
        CheckConstraint("attempts >= 0", name="ck_outbox_events_attempts_non_negative"),
        Index(
            "ix_outbox_events_pending",
            "next_attempt_at",
            "created_at",
            postgresql_where=text("published_at IS NULL"),
        ),
    )

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True)
    type: Mapped[str] = mapped_column(String(100), nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    published_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )
    attempts: Mapped[int] = mapped_column(
        Integer,
        nullable=False,
        default=0,
        server_default=text("0"),
    )
    next_attempt_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )


class ProcessedMessage(Base):
    """Consumer deduplication marker keyed by the AMQP message_id."""

    __tablename__ = "processed_messages"

    message_id: Mapped[UUID] = mapped_column(Uuid, primary_key=True)
    processed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )


class OrderNotification(Base):
    """Local consumer-side notification journal entry for an order."""

    __tablename__ = "order_notifications"
    __table_args__ = (
        UniqueConstraint("message_id", name="uq_order_notifications_message_id"),
        Index("ix_order_notifications_order_id", "order_id"),
    )

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True)
    order_id: Mapped[UUID] = mapped_column(
        Uuid,
        ForeignKey(
            "orders.id",
            name="fk_order_notifications_order_id_orders",
            ondelete="RESTRICT",
        ),
        nullable=False,
    )
    message_id: Mapped[UUID] = mapped_column(
        Uuid,
        ForeignKey(
            "processed_messages.message_id",
            name="fk_order_notifications_message_id_processed_messages",
            ondelete="RESTRICT",
        ),
        nullable=False,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
