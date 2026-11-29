"""
Discovery Agent -- entrypoint.

Consume 'sensor-data' en modo solo lectura (grupo de consumidor dedicado, nunca toca
'rules-control' ni 'detected-alerts', por lo que no puede interferir con el pipeline de
Flink), calcula estadísticas ligeras por ventana tumbling de WINDOW_SECONDS, detecta picos
(Z-score) y caídas de señal, y registra sugerencias en la Orchestrator API vía HTTP.

Tres tareas asyncio corren en paralelo:
  - consume_loop: drena Kafka y alimenta el KeyTracker (nunca bloquea con llamadas a LLM/HTTP).
  - window_flush_loop: cada WINDOW_SECONDS cierra las ventanas activas y evalúa picos.
  - signal_drop_loop: cada SIGNAL_DROP_CHECK_INTERVAL_SECONDS revisa sensores silenciosos.
"""

import asyncio
import json
import logging
import time

from aiokafka import AIOKafkaConsumer

import api_client
import llm_suggester
from config import (
    KAFKA_BROKER,
    KAFKA_GROUP_ID,
    KAFKA_TOPIC,
    SIGNAL_DROP_CHECK_INTERVAL_SECONDS,
    SIGNAL_DROP_TIMEOUT_SECONDS,
    SUGGESTION_COOLDOWN_SECONDS,
    WINDOW_SECONDS,
    ZSCORE_THRESHOLD,
)
from stats_engine import KeyTracker, extract_metrics

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
logger = logging.getLogger("discovery_agent")

tracker = KeyTracker()


def _spawn_dispatch(anomaly: dict) -> None:
    """Lanza _dispatch_suggestion (llamadas bloqueantes a Gemini + HTTP, pueden tardar
    varios segundos) en un hilo aparte via asyncio.to_thread. Imprescindible: flush_windows()
    y check_signal_drops() corren en el mismo loop de asyncio que el consumidor de Kafka
    (consume_loop) -- si _dispatch_suggestion bloqueara ese loop, el consumidor dejaría de
    mandar heartbeats a Kafka y el grupo de consumidores haría rebalance (visto en pruebas:
    UnknownMemberIdError tras ~11s de bloqueo)."""
    task = asyncio.create_task(asyncio.to_thread(_dispatch_suggestion, anomaly))
    task.add_done_callback(_log_dispatch_result)


def _log_dispatch_result(task: "asyncio.Task") -> None:
    exc = task.exception()
    if exc:
        logger.error("DISPATCH_SUGGESTION_FAILED error=%s", exc)


def _dispatch_suggestion(anomaly: dict) -> None:
    """Fase 2 + 3: LLM -> texto en lenguaje natural -> POST /suggestions."""
    logger.warning(
        "ANOMALY_DETECTED type=%s sensor=%s metric=%s zscore=%s",
        anomaly["anomaly_type"], anomaly["sensor_id"], anomaly["metric"], anomaly.get("zscore"),
    )
    severity = llm_suggester.compute_severity(anomaly)

    start = time.monotonic()
    logger.info(
        "LLM_PROMPT_SENT sensor=%s metric=%s anomaly_type=%s",
        anomaly["sensor_id"], anomaly["metric"], anomaly["anomaly_type"],
    )
    suggestion = llm_suggester.generate_suggestion_text(anomaly)
    elapsed_ms = int((time.monotonic() - start) * 1000)
    logger.info("LLM_RESPONSE_OK sensor=%s elapsed_ms=%d", anomaly["sensor_id"], elapsed_ms)

    payload = {
        "sensor_id": anomaly["sensor_id"],
        "metric": anomaly["metric"],
        "anomaly_type": anomaly["anomaly_type"],
        "anomaly_summary": {k: v for k, v in anomaly.items()
                             if k not in ("sensor_id", "metric", "anomaly_type")},
        "nl_text": suggestion["nl_text"],
        "suggested_severity": severity,
        "draft_pattern_hint": suggestion.get("draft_pattern_hint"),
    }
    api_client.post_suggestion(payload)


def flush_windows() -> None:
    """Cierra las ventanas activas (tumbling window de WINDOW_SECONDS) y evalúa picos."""
    now = time.time()
    for key in tracker.active_keys():
        sensor_id, field = key
        window_stats, max_abs_z, peak_value = tracker.pop_window(key)
        if window_stats.n == 0:
            continue

        logger.info(
            "WINDOW_CLOSED sensor=%s field=%s n=%d mean=%.3f stddev=%.3f max_abs_z=%.3f",
            sensor_id, field, window_stats.n, window_stats.mean, window_stats.stddev, max_abs_z,
        )

        if abs(max_abs_z) <= ZSCORE_THRESHOLD:
            continue
        if not tracker.cooldown_elapsed(key, now, SUGGESTION_COOLDOWN_SECONDS):
            continue

        baseline_stats = tracker.baseline.get(key)
        anomaly = {
            "sensor_id": sensor_id,
            "metric": field,
            "anomaly_type": "spike",
            "value": peak_value,
            "zscore": round(max_abs_z, 3),
            "baseline": baseline_stats.to_dict() if baseline_stats else {},
            "window": window_stats.to_dict(),
            "detected_at": now,
        }
        _spawn_dispatch(anomaly)
        tracker.mark_suggested(key, now)


def check_signal_drops() -> None:
    """Marca (una sola vez por corte) los sensores que llevan sin enviar datos más de
    SIGNAL_DROP_TIMEOUT_SECONDS."""
    now = time.time()
    for sensor_id, last_ts in list(tracker.last_seen.items()):
        if tracker.dropped.get(sensor_id):
            continue
        seconds_since = now - last_ts
        if not KeyTracker.is_signal_dropped(seconds_since, SIGNAL_DROP_TIMEOUT_SECONDS):
            continue

        tracker.dropped[sensor_id] = True
        anomaly = {
            "sensor_id": sensor_id,
            "metric": "signal",
            "anomaly_type": "signal_drop",
            "seconds_since_last_seen": round(seconds_since, 1),
            "detected_at": now,
        }
        _spawn_dispatch(anomaly)


async def consume_loop() -> None:
    consumer = AIOKafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        group_id=KAFKA_GROUP_ID,
        auto_offset_reset="latest",
    )
    await consumer.start()
    logger.info("KAFKA_CONSUMER_STARTED topic=%s group_id=%s broker=%s", KAFKA_TOPIC, KAFKA_GROUP_ID, KAFKA_BROKER)
    try:
        async for msg in consumer:
            try:
                event = json.loads(msg.value.decode("utf-8"))
            except Exception as e:
                logger.warning("EVENT_PARSE_ERROR error=%s", e)
                continue

            sensor_id = event.get("sensor_id")
            if not sensor_id:
                continue

            now = time.time()
            for field, value in extract_metrics(event).items():
                tracker.observe(sensor_id, field, value, now)
    finally:
        await consumer.stop()


async def window_flush_loop() -> None:
    while True:
        await asyncio.sleep(WINDOW_SECONDS)
        flush_windows()


async def signal_drop_loop() -> None:
    while True:
        await asyncio.sleep(SIGNAL_DROP_CHECK_INTERVAL_SECONDS)
        check_signal_drops()


async def main() -> None:
    logger.info(
        "DISCOVERY_AGENT_STARTED window_seconds=%d zscore_threshold=%.2f signal_drop_timeout=%d",
        WINDOW_SECONDS, ZSCORE_THRESHOLD, SIGNAL_DROP_TIMEOUT_SECONDS,
    )
    await asyncio.gather(consume_loop(), window_flush_loop(), signal_drop_loop())


if __name__ == "__main__":
    asyncio.run(main())
