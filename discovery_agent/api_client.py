"""
Cliente HTTP hacia la Orchestrator API (PatternStudio api/main.py).

El Discovery Agent nunca escribe directamente en persistence/suggestions_db.json -- solo la
API lo hace (convención single-writer del repo) -- así que registrar una sugerencia siempre
pasa por POST /suggestions. depends_on en docker-compose solo garantiza orden de arranque, no
que la API ya esté aceptando peticiones, de ahí el retry/backoff.
"""

import logging
import time
from typing import Optional

import requests

from config import API_URL

logger = logging.getLogger("discovery_agent.api_client")


def post_suggestion(payload: dict, retries: int = 3, backoff_s: float = 2.0) -> Optional[dict]:
    start = time.monotonic()
    for attempt in range(1, retries + 1):
        try:
            resp = requests.post(f"{API_URL}/suggestions", json=payload, timeout=5)
            resp.raise_for_status()
            elapsed_ms = int((time.monotonic() - start) * 1000)
            data = resp.json()
            logger.info(
                "SUGGESTION_POSTED id=%s sensor=%s metric=%s attempt=%d elapsed_ms=%d",
                data.get("id"), payload.get("sensor_id"), payload.get("metric"), attempt, elapsed_ms,
            )
            return data
        except Exception as e:
            logger.warning(
                "SUGGESTION_POST_FAILED attempt=%d/%d sensor=%s metric=%s error=%s",
                attempt, retries, payload.get("sensor_id"), payload.get("metric"), e,
            )
            if attempt < retries:
                time.sleep(backoff_s * attempt)
    logger.error(
        "SUGGESTION_POST_GIVEUP sensor=%s metric=%s after=%d attempts",
        payload.get("sensor_id"), payload.get("metric"), retries,
    )
    return None
