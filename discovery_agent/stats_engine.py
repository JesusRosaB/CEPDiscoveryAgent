"""
Motor estadístico ligero (System 0) del Discovery Agent.

Mantiene, por cada clave (sensor_id, field), un acumulador de media/varianza en streaming
(algoritmo de Welford) con memoria O(1) -- nunca se guardan los valores crudos -- para poder
correr en hardware Edge/gateways IoT con recursos limitados.

Se mantienen dos acumuladores por clave:
  - baseline: histórico completo, define qué es "normal" para esa clave.
  - window:   se resetea cada WINDOW_SECONDS (tumbling window), usado para decidir si la
              ventana que acaba de cerrar contiene una anomalía.

Limitación conocida: el baseline es un histórico completo (no un EWMA ni una ventana deslizante
de baseline), así que una deriva lenta y real del proceso acabará absorbiéndose como "normal" y
dejará de disparar alertas. Se documenta como mejora futura -- resolverlo hoy implicaría guardar
más estado por clave, en contra de la restricción de memoria O(1) para Edge.
"""

import time
from typing import Dict, Optional, Tuple

from config import MIN_BASELINE_SAMPLES, NON_METRIC_FIELDS

Key = Tuple[str, str]  # (sensor_id, field)


class WelfordStats:
    """Acumulador streaming de media/varianza, memoria O(1) (algoritmo de Welford)."""

    __slots__ = ("n", "mean", "m2", "min_val", "max_val")

    def __init__(self):
        self.n = 0
        self.mean = 0.0
        self.m2 = 0.0
        self.min_val: Optional[float] = None
        self.max_val: Optional[float] = None

    def update(self, x: float) -> None:
        self.n += 1
        delta = x - self.mean
        self.mean += delta / self.n
        self.m2 += delta * (x - self.mean)
        self.min_val = x if self.min_val is None else min(self.min_val, x)
        self.max_val = x if self.max_val is None else max(self.max_val, x)

    @property
    def variance(self) -> float:
        return self.m2 / self.n if self.n > 1 else 0.0

    @property
    def stddev(self) -> float:
        return self.variance ** 0.5

    def zscore(self, x: float) -> float:
        sd = self.stddev
        return 0.0 if sd == 0 else (x - self.mean) / sd

    def to_dict(self) -> dict:
        return {
            "n": self.n,
            "mean": round(self.mean, 4),
            "stddev": round(self.stddev, 4),
            "min": self.min_val,
            "max": self.max_val,
        }


def extract_metrics(event: dict) -> Dict[str, float]:
    """Extrae genéricamente los campos numéricos de un evento, excluyendo booleanos y
    campos conocidos no-métricos (timestamp, ids, etc). No asume ningún esquema fijo, así
    que captura 'temperature'/'pressure' de eventos IoT y 'amount' de eventos de negocio
    sin necesidad de listarlos explícitamente."""
    out = {}
    for k, v in event.items():
        if k in NON_METRIC_FIELDS:
            continue
        if isinstance(v, bool):  # bool es subclase de int -- excluir explícitamente
            continue
        if isinstance(v, (int, float)):
            out[k] = float(v)
    return out


class KeyTracker:
    """Estado en memoria de todas las claves (sensor_id, field) observadas."""

    def __init__(self):
        self.baseline: Dict[Key, WelfordStats] = {}
        self.window: Dict[Key, WelfordStats] = {}
        self.window_max_abs_z: Dict[Key, float] = {}
        self.window_max_abs_z_value: Dict[Key, float] = {}
        self.last_suggested_at: Dict[Key, float] = {}
        self.last_seen: Dict[str, float] = {}
        self.dropped: Dict[str, bool] = {}

    def observe(self, sensor_id: str, field: str, value: float, now: float) -> None:
        key = (sensor_id, field)
        baseline = self.baseline.setdefault(key, WelfordStats())
        window = self.window.setdefault(key, WelfordStats())

        if baseline.n >= MIN_BASELINE_SAMPLES:
            z = baseline.zscore(value)
            if abs(z) > abs(self.window_max_abs_z.get(key, 0.0)):
                self.window_max_abs_z[key] = z
                self.window_max_abs_z_value[key] = value

        baseline.update(value)
        window.update(value)

        self.last_seen[sensor_id] = now
        if self.dropped.get(sensor_id):
            self.dropped[sensor_id] = False  # la señal se recuperó

    def active_keys(self):
        return list(self.window.keys())

    def pop_window(self, key: Key) -> Tuple[WelfordStats, float, Optional[float]]:
        """Devuelve (stats_de_la_ventana, max_abs_z, valor_del_pico) y resetea la ventana,
        dejando el baseline intacto."""
        window = self.window.pop(key, WelfordStats())
        max_z = self.window_max_abs_z.pop(key, 0.0)
        peak_value = self.window_max_abs_z_value.pop(key, None)
        return window, max_z, peak_value

    def cooldown_elapsed(self, key: Key, now: float, cooldown_seconds: int) -> bool:
        last = self.last_suggested_at.get(key, 0.0)
        return (now - last) > cooldown_seconds

    def mark_suggested(self, key: Key, now: float) -> None:
        self.last_suggested_at[key] = now

    def seconds_since_seen(self, sensor_id: str, now: float) -> Optional[float]:
        last_ts = self.last_seen.get(sensor_id)
        return None if last_ts is None else now - last_ts

    @staticmethod
    def is_signal_dropped(seconds_since_last_seen: float, timeout_seconds: float) -> bool:
        """Regla de decisión de caída de señal, extraída como función pura para que tanto
        main.py (en producción) como la suite de evaluación (offline, sin Kafka) usen
        exactamente el mismo criterio."""
        return seconds_since_last_seen > timeout_seconds
