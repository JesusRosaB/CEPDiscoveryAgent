"""
Traductor de contexto a prompt (System 1) del Discovery Agent.

Empaqueta el resumen estadístico de una anomalía detectada por stats_engine en un prompt y lo
envía a un LLM vía OpenRouter (no al Gemini directo que usa la Orchestrator API para
/ai-generate) para devolver una sugerencia en lenguaje natural lista para mostrarse al
operador.

Se usa deliberadamente un proveedor/modelo distinto al de /ai-generate: el Discovery Agent está
pensado para correr desatendido en Edge/IoT, generando una sugerencia por cada anomalía
detectada -- necesita un modelo barato y sin límites de cuota agresivos (el free tier directo
de Gemini para gemini-2.5-flash es de solo 20 peticiones/día), no el modelo más capaz posible.
gemini-2.5-flash-lite vía OpenRouter cuesta ~3x menos que Gemini Flash directo y no tiene ese
techo diario.
"""

import json
import logging
import time
from typing import Optional

from openai import OpenAI

from config import OPENROUTER_API_KEY, OPENROUTER_BASE_URL, OPENROUTER_MODEL

_client = None
if OPENROUTER_API_KEY:
    _client = OpenAI(base_url=OPENROUTER_BASE_URL, api_key=OPENROUTER_API_KEY)

DISCOVERY_SYSTEM_PROMPT = """Eres un asistente de monitorización que redacta sugerencias de reglas
de detección para PatternStudio (una plataforma de Complex Event Processing sobre Apache Flink).

Se te da el resumen estadístico de una anomalía detectada automáticamente sobre un flujo de
sensores. Tu trabajo es devolver SOLO un JSON con este formato:

{
  "nl_text": "Instrucción en lenguaje natural e imperativa, lista para pegarse en el Asistente IA
               de PatternStudio (ej: 'Crea una alerta si la temperatura del sensor_A supera 132',
               en ESPAÑOL, tono conciso y técnico. Debe ser autosuficiente: no asumas que el
               lector ve las estadísticas originales.",
  "draft_pattern_hint": {
    "window_type": "simple",
    "field": "<nombre de campo>",
    "operator": ">|<|>=|<=",
    "value": <numero>
  }
}

Reglas:
- "draft_pattern_hint" es una pista aproximada, no necesita ser exacta.
- Respeta el campo "direction" de la anomalía: si es "above" (zscore positivo) la regla debe
  detectar valores POR ENCIMA de un umbral (ej: 'supera 132'); si es "below" (zscore negativo)
  debe detectar valores POR DEBAJO de un umbral (ej: 'Crea una alerta si la presión del
  sensor_B cae por debajo de 2.1'). Nunca inviertas la dirección.
- Usa el nombre de campo EXACTO de "metric" (sin traducirlo) dentro de "draft_pattern_hint".
- Si "anomaly_type" es "signal_drop", omite "draft_pattern_hint" (no hay ventana de tipo
  "ausencia de eventos" soportada hoy en el motor) y limita "nl_text" a describir el problema
  para revisión manual.
- Responde solo con el JSON, sin explicaciones adicionales ni bloques de código.
"""


def build_prompt(anomaly: dict) -> str:
    payload = dict(anomaly)
    if anomaly.get("anomaly_type") == "spike" and anomaly.get("zscore") is not None:
        # Dirección explícita y calculada en código: el LLM tendía a redactar 'supera X' también
        # para caídas por debajo de la línea base (evaluación RQ4 de la revisión).
        payload["direction"] = "above" if anomaly["zscore"] > 0 else "below"
    return f"{DISCOVERY_SYSTEM_PROMPT}\n\nANOMALIA DETECTADA:\n{json.dumps(payload, ensure_ascii=False)}\n\nJSON:"


def deterministic_hint(anomaly: dict, llm_hint: Optional[dict]) -> Optional[dict]:
    """Pista estructural cuyo campo y dirección salen del registro de anomalía, no del LLM. Del
    LLM solo se conserva el umbral propuesto, y únicamente si es admisible (ver
    admissible_threshold). Devuelve None para signal_drop (no hay tipo de regla de ausencia)."""
    if anomaly.get("anomaly_type") != "spike":
        return None
    proposed = (llm_hint or {}).get("value")
    return {
        "window_type": "simple",
        "field": anomaly["metric"],
        "operator": ">=" if anomaly["zscore"] > 0 else "<=",
        "value": admissible_threshold(proposed, anomaly["value"], anomaly["baseline"]["mean"]),
    }


def admissible_threshold(proposed, observed: float, baseline_mean: float) -> float:
    """Un umbral es admisible si está estrictamente más allá de la media base, en el lado de la
    anomalía, y no es más extremo que el valor observado: así la regla dispara ante una
    repetición de la anomalía observada y no ante el valor normal. Si no lo es, se usa el
    propio valor observado."""
    try:
        t = float(proposed)
    except (TypeError, ValueError):
        return observed
    ok = (baseline_mean < t <= observed) if observed > baseline_mean else (observed <= t < baseline_mean)
    return t if ok else observed


def _fallback_suggestion(anomaly: dict) -> dict:
    """Plantilla determinista usada cuando Gemini no está configurado o la llamada falla.
    Un agente desatendido no puede permitirse perder la anomalía silenciosamente."""
    if anomaly["anomaly_type"] == "signal_drop":
        nl_text = (
            f"El sensor '{anomaly['sensor_id']}' lleva {anomaly.get('seconds_since_last_seen', '?')} "
            f"segundos sin enviar datos. Revisa su conectividad; si es un corte esperado, ignora "
            f"esta sugerencia."
        )
        return {"nl_text": nl_text, "draft_pattern_hint": None}

    nl_text = (
        f"Crea una alerta si '{anomaly['metric']}' del sensor '{anomaly['sensor_id']}' "
        f"{'alcanza o supera' if anomaly['zscore'] > 0 else 'cae a o por debajo de'} "
        f"{anomaly['value']:.2f} (se observó un pico con Z-score {anomaly['zscore']:.2f} frente "
        f"a una media histórica de {anomaly['baseline']['mean']:.2f})."
    )
    return {"nl_text": nl_text, "draft_pattern_hint": deterministic_hint(anomaly, None)}


def generate_suggestion_text(anomaly: dict) -> dict:
    """Devuelve {'nl_text': str, 'draft_pattern_hint': dict|None}. Nunca lanza -- ante
    cualquier fallo con el LLM, degrada a una plantilla determinista en vez de perder la
    anomalía detectada."""
    if not _client:
        return _fallback_suggestion(anomaly)
    try:
        prompt = build_prompt(anomaly)
        start = time.monotonic()
        resp = _client.chat.completions.create(
            model=OPENROUTER_MODEL,
            messages=[{"role": "user", "content": prompt}],
            max_tokens=1024,  # la respuesta esperada son <300 tokens de JSON; sin este límite
            # OpenRouter evalúa viabilidad económica contra el techo por defecto del modelo
            # (65535 tokens), rechazando la petición con 402 aunque el saldo real cubra de
            # sobra el uso típico -- visto en la práctica con una cuenta de saldo bajo.
        )
        elapsed_ms = int((time.monotonic() - start) * 1000)
        text = resp.choices[0].message.content.strip()
        if "```json" in text:
            text = text.split("```json")[1].split("```")[0]
        elif "```" in text:
            text = text.split("```")[1].split("```")[0]
        data = json.loads(text[text.find('{'):text.rfind('}') + 1])
        # El LLM solo aporta el texto y un umbral propuesto; campo y dirección de la pista se
        # fijan en código a partir de la anomalía (deterministic_hint).
        data["_llm_hint"] = data.get("draft_pattern_hint")
        data["draft_pattern_hint"] = deterministic_hint(anomaly, data.get("draft_pattern_hint"))
        data["_llm_elapsed_ms"] = elapsed_ms
        usage = getattr(resp, "usage", None)
        if usage is not None:
            data["_llm_prompt_tokens"] = getattr(usage, "prompt_tokens", None)
            data["_llm_completion_tokens"] = getattr(usage, "completion_tokens", None)
            data["_llm_total_tokens"] = getattr(usage, "total_tokens", None)
        return data
    except Exception as e:
        logging.getLogger("discovery_agent.llm_suggester").warning(
            "LLM_CALL_FAILED sensor=%s error=%s -- usando plantilla de respaldo",
            anomaly.get("sensor_id"), e,
        )
        return _fallback_suggestion(anomaly)


def compute_severity(anomaly: dict) -> str:
    """Umbral determinista en Python -- no se delega en el LLM, que es poco fiable para
    lo que en el fondo es una tabla de umbrales sobre |z| / duración del corte."""
    if anomaly["anomaly_type"] == "signal_drop":
        from config import SIGNAL_DROP_TIMEOUT_SECONDS
        seconds = anomaly.get("seconds_since_last_seen", 0)
        if seconds >= 3 * SIGNAL_DROP_TIMEOUT_SECONDS:
            return "critical"
        return "warning"

    abs_z = abs(anomaly.get("zscore", 0.0))
    if abs_z >= 6:
        return "critical"
    if abs_z >= 4.5:
        return "warning"
    return "info"
