"""Служебная команда оператора: переотправить исходящие поручения с момента T."""

import argparse
import logging
from collections.abc import Sequence
from datetime import datetime

from auth.database.dto import OutboxTarget
from auth.database.interface import AuthDatabase
from auth.database.postgres import PostgresAuthDatabase
from auth.logs import configure_logging
from auth.outbox import OutboxDelivery, OutboxSender
from auth.settings import WorkerSettings

logger = logging.getLogger(__name__)


def _parse_since(raw: str) -> datetime:
    try:
        parsed = datetime.fromisoformat(raw)
    except ValueError as error:
        raise argparse.ArgumentTypeError(f"invalid ISO 8601 timestamp: {raw}") from error
    if parsed.tzinfo is None:
        raise argparse.ArgumentTypeError("timestamp must include timezone (e.g. ...Z)")
    return parsed


def main(
    argv: Sequence[str] | None = None,
    *,
    settings: WorkerSettings | None = None,
    database: AuthDatabase | None = None,
    sender: OutboxSender | None = None,
) -> int:
    parser = argparse.ArgumentParser(prog="python -m auth.resend_outbox")
    parser.add_argument("--since", required=True, type=_parse_since)
    parser.add_argument("--target", choices=[t.value for t in OutboxTarget], default=None)
    args = parser.parse_args(argv)

    cfg = settings or WorkerSettings()
    configure_logging(cfg.log_level)
    owns_db = database is None
    db = database or PostgresAuthDatabase(cfg.database_url, cfg.database_connect_timeout)
    delivery = OutboxDelivery.from_settings(db, cfg, sender=sender)
    try:
        target = OutboxTarget(args.target) if args.target else None
        result = delivery.resend_since(args.since, target=target)
        logger.info(
            "outbox resend finished",
            extra={
                "since": args.since.isoformat(),
                "target": args.target,
                "requeued": result.requeued,
                "delivered": result.delivered,
                "failed": result.failed,
            },
        )
        return 0 if result.failed == 0 else 1
    finally:
        delivery.close()
        if owns_db:
            db.close()


if __name__ == "__main__":
    raise SystemExit(main())
