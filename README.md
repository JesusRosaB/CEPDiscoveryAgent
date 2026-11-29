# CEPDiscoveryAgent

Anomaly-triggered, LLM-assisted, human-approved rule suggestion for Complex Event Processing (CEP).

CEPDiscoveryAgent watches a stream of sensor events, detects anomalies with lightweight online
statistics, asks an LLM to turn each anomaly into a proposed CEP rule in plain language, and
leaves the decision to a person: nothing is deployed until an operator approves it in the web UI.
It runs on top of **PatternStudio**, a Flink-based CEP platform with hot rule deployment, which is
included in this repository.

```
sensors ──► Kafka (sensor-data) ──► Flink job ──► alerts (WebSocket / UI)
                 │                      ▲
                 ▼                      │ rules-control (hot deploy)
          Discovery Agent ──► LLM ──► API: pending suggestion ──► operator approves ──┘
```

## What is in the stack

| Service | Role | Port (localhost) |
|---|---|---|
| `frontend` | Web UI (rule wizard, alerts, pending suggestions) behind nginx | 80 |
| `api` | FastAPI Orchestrator: rules, suggestions, approval endpoint | 8000 |
| `discovery-agent` | Detector (Z-score spikes, signal drops) + LLM translator | – |
| `jobmanager`, `taskmanager`, `job-submitter` | Apache Flink 1.17.1 (PyFlink) rule engine | 8081 |
| `kafka`, `zookeeper` | Event bus (`sensor-data`, `rules-control`, `detected-alerts`) | 9092 |
| `datagen` | Optional demo data generator | – |

## Quick start

Requirements: Docker ≥ 20.10 with Compose v2, about 8 GB of free RAM, and an
[OpenRouter](https://openrouter.ai/) API key.

```bash
git clone https://github.com/JesusRosaB/CEPDiscoveryAgent.git
cd CEPDiscoveryAgent
cp .env.example .env          # then edit .env and set OPENROUTER_API_KEY
docker compose up -d --build
```

The first start takes a few minutes (image downloads and builds). Then open:

- UI: <http://localhost>
- API docs: <http://localhost:8000/docs>
- Flink dashboard: <http://localhost:8081>

To stop: `docker compose down`.

### Try it

`datagen` publishes random sensor values. To force an anomaly and watch the full path
(detection → LLM suggestion → approval → deployed rule), inject an outlier:

```bash
docker compose exec discovery-agent python tools/inject_test_event.py --sensor sensor_A --field temperature --value 500
```

Within one window (60 s by default) a pending suggestion appears in the UI. Approve it and the rule
is deployed to Flink without restarting anything. Signal-drop suggestions are informational:
approving one only acknowledges it and deploys no rule. If you use your own data, send JSON events to the
`sensor-data` topic (`localhost:9092`) with a `sensor_id` and numeric fields, for example
`{"sensor_id": "s1", "temperature": 21.5, "timestamp": 1760000000.0}`. Stop the demo generator with
`docker compose stop datagen` so that only your traffic reaches Kafka.

## Configuration

All settings go in `.env` (copy of `.env.example`).

| Variable | Default | Meaning |
|---|---|---|
| `OPENROUTER_API_KEY` | – (required) | LLM used by the Discovery Agent |
| `OPENROUTER_MODEL` | `google/gemini-2.5-flash-lite` | Any OpenRouter model id |
| `GEMINI_API_KEY` | – (optional) | Only for the UI's natural-language rule generator (`/ai-generate`) |
| `WINDOW_SECONDS` | `60` | Tumbling-window length used by the detector |
| `ZSCORE_THRESHOLD` | `3.0` | Z-score above which a window is flagged as a spike |
| `SIGNAL_DROP_TIMEOUT_SECONDS` | `30` | Silence after which a sensor is flagged as dropped |
| `HTTP_PORT` | `80` | Local port of the web UI |

More detector knobs (minimum baseline samples, suggestion cooldown, Kafka group id) are read from
environment variables in [`discovery_agent/config.py`](discovery_agent/config.py).

Rules and suggestions are stored as JSON in `persistence/` (mounted into the API container), so
they survive restarts. Delete the files there to reset.

## Use your own domain

The UI and API are served from a single origin: nginx serves the front end and proxies `/api` to
the Orchestrator API, so no URL is hard-coded. To publish it under a domain with HTTPS, use the
included Caddy overlay.

1. Point a DNS `A`/`AAAA` record for your domain (for example `cep.example.com`) to the server, and
   open ports 80 and 443 on its firewall.
2. Create a password hash and add the domain settings to `.env`:

   ```bash
   docker run --rm caddy:2-alpine caddy hash-password --plaintext 'choose-a-password'
   ```

   ```bash
   DOMAIN=cep.example.com
   BASIC_AUTH_USER=admin
   BASIC_AUTH_HASH=$$2a$$14$$...   # the hash, with every $ written as $$
   ```

3. Start the stack with the overlay (Compose ≥ 2.24):

   ```bash
   docker compose -f docker-compose.yml -f docker-compose.domain.yml up -d --build
   ```

Caddy obtains and renews the TLS certificate automatically and is then the only public entry
point. If you already have your own reverse proxy (Traefik, nginx, Cloudflare Tunnel…), skip the
overlay and forward your domain to the `frontend` service (port 80 in the container, `HTTP_PORT` on
the host); keep WebSocket upgrades enabled for `/api/ws/alerts`.

### Security

**The Orchestrator API has no authentication of its own**, and `POST /suggestions/{id}/approve`
deploys a rule to the live pipeline. By default every published port is bound to `127.0.0.1`.
Before exposing the tool beyond your machine, put authentication in front of it (the Caddy overlay
does this with basic auth) or run it only inside a trusted network. Do not publish Kafka (9092),
the API (8000) or the Flink dashboard (8081) to the internet.

## Edge and multi-node deployment

For clusters of small devices (for example Raspberry Pi), `docker-compose-master.yml` runs Kafka,
the Flink JobManager, the API and the Discovery Agent on one node, and `docker-compose-slave.yml`
adds a Flink TaskManager on each additional machine. Set `MASTER_IP`, `WORKER_IP` and
`JOB_PARALLELISM` in `.env` on each node, then:

```bash
docker compose -f docker-compose-master.yml up -d --build   # master
docker compose -f docker-compose-slave.yml up -d --build    # each worker
```

All nodes need to be on the same network and have the `flink_job/` folder.

## Rule format

Rules are JSON documents, created in the UI wizard, via `POST /patterns`, or suggested by the
Discovery Agent. Window types: `simple`, `tumbling`, `sliding`, `session`, `join`, `sequence`.
Aggregators: `avg`, `sum`, `max`, `min`, `count`, `stddev`, `variance`, `p50`, `p90`, `p95`,
`p99`, `rate`, `delta`.

```json
{
  "name": "High latency (P95)",
  "severity": "warning",
  "window_type": "sliding",
  "logic": {
    "field": "latency_ms",
    "window_seconds": 120,
    "aggregator": "p95",
    "operator": ">",
    "value": 500
  }
}
```

```bash
curl -X POST http://localhost:8000/patterns -H "Content-Type: application/json" -d @rule.json
```

Main endpoints: `GET/POST /patterns`, `DELETE /patterns/{id}`, `GET /suggestions?status=pending`,
`POST /suggestions/{id}/approve`, `POST /suggestions/{id}/reject`, WebSocket `/ws/alerts`. The
full list is in the API docs.

## Troubleshooting

- **`NoBrokersAvailable` in the API logs**: Kafka is still starting. Wait about 30 s, then
  `docker compose restart api`.
- **No suggestions appear**: check `docker compose logs -f discovery-agent`. A sensor needs
  `MIN_BASELINE_SAMPLES` (30) readings before spikes are evaluated, and after a suggestion the same
  sensor and metric stay quiet for `SUGGESTION_COOLDOWN_SECONDS` (300 s).
- **Suggestion approval fails**: `OPENROUTER_API_KEY` is missing or invalid in `.env`. Recreate the
  containers after editing it: `docker compose up -d`.
- **Flink job missing**: `docker compose logs job-submitter`, then `docker compose up -d job-submitter`.

## Citation and licence

If you use this software, please cite the paper (see [`CITATION.cff`](CITATION.cff)):

> J. Rosa-Bilbao. *Discovery Agent: A Lightweight, LLM-Assisted Human-in-the-Loop Pipeline for
> Anomaly-Triggered Rule Suggestion in Edge-Deployed Complex Event Processing.* Ad Hoc Networks,
> 2026.

The code, data and raw results used in the paper's evaluation are archived on Zenodo:

> Rosa-Bilbao, J. (2026). *Discovery Agent: replication package (code, data and results)* (Version
> 1.0.0) [Dataset]. Zenodo. <https://doi.org/10.5281/zenodo.23989909>

This repository contains only the tool itself.

MIT licence, see [`LICENSE`](LICENSE). Contact: Jesús Rosa-Bilbao, UCASE Software Engineering
Research Group, University of Cadiz, <jesus.rosa@uca.es>.
