"""Lambda handler for jobs/ingestion/{{name}}_lambda/handler.py.

Compute unit invoked by a Step Function or event source.
"""

from __future__ import annotations

from typing import Any, TypedDict

from lib.utils.logger import get_logger

logger = get_logger(__name__)


class LambdaResponse(TypedDict):
    """Explicit return shape for the handler."""

    statusCode: int
    body: dict[str, Any]


def _process(event: dict[str, Any]) -> dict[str, Any]:
    """Core logic. Replace with real ingestion work for {{name}}."""
    records = event.get("records", [])
    return {"processed": len(records)}


def handler(event: dict[str, Any], context: Any) -> LambdaResponse:
    """Entry point. Typed event/context, structured logging, explicit returns."""
    logger.info("Invoked", extra={"extra_fields": {"keys": list(event.keys())}})
    try:
        result = _process(event)
        return {"statusCode": 200, "body": result}
    except Exception as exc:  # noqa: BLE001 - surface as a clean error response
        logger.exception("Handler failed")
        return {"statusCode": 500, "body": {"error": str(exc)}}
