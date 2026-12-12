"""Local receiver with independently committed receipts and injected faults."""

import os
from datetime import datetime
from typing import Literal

from ..core.delivery import DeliveryResult
from ..core.model import stamp
from ..core.outbox import Claim
from ..core.storage import Database

SIMULATED_CRASH_EXIT = 75


class SimulatedInbox:
    def __init__(
        self,
        database: Database,
        *,
        supports_idempotency: bool = True,
        fault: Literal["none", "timeout", "before_timeout", "exit"] = "none",
    ) -> None:
        self.database = database
        self.channel = "local_inbox" if supports_idempotency else "one_shot_inbox"
        self.supports_idempotency = supports_idempotency
        self.fault = fault

    def send(self, alert: Claim, *, idempotency_key: str, now: datetime) -> DeliveryResult:
        if self.fault == "before_timeout":
            raise TimeoutError("No acknowledgement received")
        key = idempotency_key if self.supports_idempotency else None
        with self.database.transaction(write=True) as connection:
            row = connection.execute(
                """
                INSERT INTO receiver_inbox (alert_key, channel, received_at, idempotency_key)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(channel, idempotency_key) DO NOTHING
                RETURNING id
                """,
                (alert.key, self.channel, stamp(now), key),
            ).fetchone()
            if row is None:
                row = connection.execute(
                    "SELECT id FROM receiver_inbox WHERE channel = ? AND idempotency_key = ?",
                    (self.channel, key),
                ).fetchone()
            receipt = str(row["id"])
        if self.fault == "exit":
            # Only used in the demo's child process, after the receive commits.
            os._exit(SIMULATED_CRASH_EXIT)
        if self.fault == "timeout":
            raise TimeoutError("No acknowledgement received")
        return DeliveryResult("delivered", receipt)
