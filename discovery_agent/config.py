import os

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:29092")
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY")
API_URL = os.getenv("API_URL", "http://api:8000")

# El Discovery Agent usa OpenRouter (no Gemini directo) para su propio LLM -- deliberadamente
# un modelo distinto (más barato, sin el límite de 20 peticiones/día del free tier de Gemini)
# al que usa el /ai-generate original de PatternStudio, acorde al perfil de coste/disponibilidad
# de un agente pensado para correr de forma desatendida en Edge/IoT.
OPENROUTER_API_KEY = os.getenv("OPENROUTER_API_KEY")
OPENROUTER_MODEL = os.getenv("OPENROUTER_MODEL", "google/gemini-2.5-flash-lite")
OPENROUTER_BASE_URL = "https://openrouter.ai/api/v1"

WINDOW_SECONDS = int(os.getenv("WINDOW_SECONDS", "60"))
ZSCORE_THRESHOLD = float(os.getenv("ZSCORE_THRESHOLD", "3.0"))
SIGNAL_DROP_TIMEOUT_SECONDS = int(os.getenv("SIGNAL_DROP_TIMEOUT_SECONDS", "30"))
SIGNAL_DROP_CHECK_INTERVAL_SECONDS = int(os.getenv("SIGNAL_DROP_CHECK_INTERVAL_SECONDS", "15"))
MIN_BASELINE_SAMPLES = int(os.getenv("MIN_BASELINE_SAMPLES", "30"))
SUGGESTION_COOLDOWN_SECONDS = int(os.getenv("SUGGESTION_COOLDOWN_SECONDS", "300"))

KAFKA_TOPIC = "sensor-data"  # solo lectura -- nunca rules-control ni detected-alerts
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "discovery-agent-stats-v1")

# Campos que nunca se tratan como métricas numéricas aunque su valor sea int/float
NON_METRIC_FIELDS = {"timestamp", "sensor_id", "id", "type", "event_type", "order_id", "status"}
