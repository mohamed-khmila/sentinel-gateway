# sentinel-gateway

**An edge gateway for a fleet of vibration-monitoring nodes. It ingests MQTT telemetry that arrives late, duplicated or with gaps, tracks which machines are healthy and which nodes are alive, raises de-duplicated alerts, rolls out firmware in staged waves that halt on their own when a build is bad, and shows all of it on a live dashboard.**

[![CI](https://github.com/mohamed-khmila/sentinel-gateway/actions/workflows/ci.yml/badge.svg)](https://github.com/mohamed-khmila/sentinel-gateway/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.11%20%7C%203.12-blue)
![mypy](https://img.shields.io/badge/mypy-strict-blue)
![Coverage](https://img.shields.io/badge/coverage-92%25-brightgreen)
![License](https://img.shields.io/badge/license-MIT-lightgrey)

![Live dashboard: 12 machines, two of them in ALARM, one completed rollout and one halted rollout](docs/dashboard.png)

*Figure 1. The dashboard during a real run against the fleet simulator. Twelve nodes report. Two machines have developed a bearing fault and are in ALARM (red). Rollout #1 (a good build) completed: 10 nodes confirmed the update, and the 2 ALARM nodes were deliberately skipped. Rollout #2 (a bad build) was halted by the gateway after its first wave, before it could reach the rest of the fleet.*

This repository is the third part of a small end-to-end IoT system:

| Repository | Layer | What it does |
|---|---|---|
| [vibesentinel](https://github.com/mohamed-khmila/vibesentinel) | Sensor node (ESP32, FreeRTOS, C) | Listens to vibration, runs a TinyML model on the device, publishes health over MQTT |
| [ironboot](https://github.com/mohamed-khmila/ironboot) | Bootloader (STM32, bare-metal C) | Verifies signed firmware and updates without bricking, even if power fails mid-update |
| **sentinel-gateway** (this one) | Edge gateway (Python, asyncio) | Collects what the fleet says, decides what deserves attention, updates the fleet safely |

---

## Contents

1. [Why a gateway at all](#1-why-a-gateway-at-all)
2. [Architecture](#2-architecture)
3. [Ingestion: the network lies, a little](#3-ingestion-the-network-lies-a-little)
4. [Fleet liveness: two witnesses are better than one](#4-fleet-liveness-two-witnesses-are-better-than-one)
5. [Alerts that people do not learn to ignore](#5-alerts-that-people-do-not-learn-to-ignore)
6. [Staged OTA rollouts with automatic halt](#6-staged-ota-rollouts-with-automatic-halt)
7. [Storage on a small edge device](#7-storage-on-a-small-edge-device)
8. [HTTP API and live dashboard](#8-http-api-and-live-dashboard)
9. [Getting started](#9-getting-started)
10. [Testing strategy](#10-testing-strategy)
11. [Design decisions and trade-offs](#11-design-decisions-and-trade-offs)
12. [Limitations and future work](#12-limitations-and-future-work)
13. [Repository layout](#13-repository-layout)

---

## 1. Why a gateway at all

A sensor node that reports "bearing fault on fan 7" has done its job only if somebody hears it. Between the node and that somebody sits a layer that is easy to underestimate. It has to answer questions that no single node can answer on its own:

* *Is fan 7 really fine, or has its sensor simply stopped talking?* Silence and health look identical if you only read the data.
* *Did we receive everything?* A node that lost Wi-Fi for an hour may have overwritten part of its buffer. A chart that draws a smooth line across that hour is lying.
* *Is this the first alert about fan 7 today, or the fortieth?* A system that pages the maintenance team forty times will soon be muted.
* *How do we update 200 nodes without risking 200 nodes?* A bad build sent to everyone at once is the classic way an IoT fleet goes dark.

In industrial settings this layer usually runs **at the edge**, on a small computer in the plant (a Raspberry Pi, an industrial PC), rather than in the cloud. The plant keeps working when the internet link drops, the data stays on site, and the latency between "machine in ALARM" and "light turns red" stays in the milliseconds. sentinel-gateway is that layer for VibeSentinel nodes, written so that each of the questions above is answered by a small, separately tested component.

## 2. Architecture

```
                     MQTT (QoS 1)                                       HTTP
 ┌──────────────┐   vibesentinel/<dev>/status      ┌───────────────────────────────────────┐
 │ VibeSentinel │   vibesentinel/<dev>/telemetry   │              Gateway core             │   REST  ┌───────────┐
 │    nodes     │ ───────────────────────────────▶ │  ingest ─▶ store (SQLite, WAL)        │ ──────▶ │ dashboard │
 │  (or the     │   vibesentinel/<dev>/event       │     │                                 │   SSE   │ (vanilla  │
 │  simulator)  │                                  │     ├──▶ fleet registry (liveness)    │ ──────▶ │    JS)    │
 │              │ ◀─────────────────────────────── │     ├──▶ alert manager                │         └───────────┘
 └──────────────┘   vibesentinel/<dev>/cmd         │     └──▶ rollout controller ──┐       │
        ▲                                          │              event bus ◀──────┘       │
        │                                          └───────────────────────────────────────┘
   Mosquitto broker
```

The design follows one rule strictly: **the core has no network code and no clock of its own.** `Gateway.handle(topic, payload)` takes a message, and every component receives the current time as an argument. The MQTT bridge (`mqtt.py`) and the HTTP server (`api.py`) are thin adapters around it. In practice this means that a test can replay "node boots, sends 30 records, loses Wi-Fi, comes back with a gap, enters ALARM, gets an OTA command" in a few milliseconds, with a fake clock, and check every intermediate state. The same core then runs unchanged behind real sockets.

| Module | Responsibility |
|---|---|
| `ingest.py` | Topic parsing, payload validation (pydantic), duplicate and gap detection, clock repair |
| `fleet.py` | Device registry, liveness from two sources, health state, sparkline history |
| `alerts.py` | Five rules, de-duplication by (device, rule), auto-resolve, acknowledge |
| `rollout.py` | Staged OTA state machine: waves, timeouts, soak time, auto-halt, interlocks |
| `store.py` | SQLite time series with hourly roll-ups and retention |
| `service.py` | The core: routes each message through the components above |
| `bus.py` | In-process publish/subscribe that feeds the live dashboard |
| `mqtt.py` | Broker connection with exponential back-off reconnect |
| `api.py` | REST endpoints, Server-Sent Events stream, static dashboard |

## 3. Ingestion: the network lies, a little

MQTT with QoS 1 guarantees delivery *at least once*, not *exactly once*, and the node's own store-and-forward queue (see the VibeSentinel README) replays old records after an outage. The ingestion layer therefore treats every message with polite suspicion. Each telemetry record carries a per-node sequence number, and the `SequenceTracker` classifies it:

| Last seen | Arrives | Verdict | What the gateway does |
|---|---|---|---|
| (nothing) | 17 | `first` | Store it, start tracking |
| 17 | 18 | `in_order` | Store it |
| 18 | 18 | `duplicate` | Drop it silently (a broker redelivery after reconnect) |
| 18 | 25 | `gap` | Store 25, record that 6 records (19 to 24) are missing; raise `data_loss` if the gap is large |
| 25 | 3 | `reset` | The node rebooted and its counter restarted; start again from 3 |

The last case is subtler than it looks. During the live demo for this README, restarting the simulator made every node come back with sequence numbers 1, 2, 3, which the tracker at first read as old duplicates, so the whole fleet went "silent" on the dashboard while data was in fact flowing. The fix was to treat a node's `online` status message as a fresh start for its sequence, and the scenario is now a regression test (`test_fast_reboot_without_last_will_is_handled`). It is a good example of a bug that unit tests of the tracker alone would never find, because each component was correct on its own.

**Clocks.** Until a node has synchronised with NTP, it stamps records with its uptime in milliseconds, so a record might claim to be from "4 213 ms after 1970". Anything earlier than November 2023 cannot be a real Unix time, so the gateway substitutes its own receive time and marks the record `synced=0`. The data is kept, and nobody has to wonder why a chart starts in 1970.

**Validation.** Every payload goes through a pydantic model. A malformed message (bad JSON, a missing field, a negative RMS) is counted in `rejected_payloads` and logged, but it never crashes the ingestion loop. A single misbehaving node must not take down monitoring for the other 199.

## 4. Fleet liveness: two witnesses are better than one

How does the gateway know that a node is alive? There are two sources, and each one alone is misleading:

1. **The MQTT Last Will.** When a node connects, it registers an `offline` message with the broker. If the TCP session dies without a clean disconnect (the node lost power, say), the broker publishes it for the node. This is fast, but it only fires after the keep-alive expires (90 s for a 60 s keep-alive), and it says nothing about a node that is still connected while its sampling task has hung.
2. **The data heartbeat.** A healthy VibeSentinel node publishes at least every 15 minutes, even when nothing changes. If no telemetry arrives for `SG_HEARTBEAT_TIMEOUT_S` (20 minutes by default), the node is reported **silent**, even though its TCP session looks perfectly fine.

A device is shown as `online` only when both witnesses agree. The distinction between `offline` and `silent` matters in practice: the first usually means a power or network problem, the second usually means a firmware problem, and they go to different people.

## 5. Alerts that people do not learn to ignore

The alert manager has deliberately few rules, each of which maps to something a maintenance team can act on:

| Rule | Severity | Raised when |
|---|---|---|
| `machine_warning` | warning | a node enters WARNING |
| `machine_alarm` | critical | a node enters ALARM |
| `node_offline` | warning | the Last Will fired or the heartbeat timed out |
| `data_loss` | info | a sequence gap of at least `SG_GAP_ALERT_THRESHOLD` records |
| `ota_failed` | warning | a node reports that an update failed |

An alert is identified by the pair (device, rule). While it is open, repeated triggers only increase its counter and update its timestamp. So a loose sensor that flaps between NORMAL and WARNING all afternoon produces **one** alert with `count=37`, not 37 notifications. Alerts resolve automatically when their condition clears (the state returns to NORMAL, the node comes back online), and a person can acknowledge an alert to say "seen, we are on it" without pretending that it is resolved.

## 6. Staged OTA rollouts with automatic halt

This is the part of the gateway that most directly protects the fleet. The VibeSentinel firmware and the ironboot bootloader already guarantee that a *single* node survives a bad update: it boots the new image in a "pending" state, runs a self-test, and rolls back on its own if the test fails. What they cannot do is stop the gateway from sending the same bad image to every other node. The rollout controller adds that fleet-level safety net.

**How a rollout proceeds.** Take 40 nodes and the default plan `waves = [0.1, 0.5, 1.0]`, `max_failure_ratio = 0.2`:

1. **Wave 1 (canary).** 4 nodes (10 %) receive `{"ota": "<url>"}` on their `cmd` topic. Each must report `ota_confirmed` (its post-update self-test passed) within `wave_timeout_s` (600 s by default). A node that reports `ota_failed`, or says nothing, counts as a failure.
2. **Decision.** If at most 20 % of the wave failed, the rollout **soaks** for `soak_s` (120 s by default), because some bad builds pass their self-test and then crash a minute later. Then wave 2 brings the total to 20 nodes, and wave 3 to all 40.
3. **Halt.** If 2 of the 4 canaries fail (50 % > 20 %), the rollout is **halted**. No further node is touched, a human gets an alert, and the 2 failed nodes have already rolled back on their own.

**Interlocks.** Two kinds of node are never updated, even when their wave comes:

* A node whose machine is in **ALARM**. That machine needs monitoring more than ever, and an update means a reboot, during which the node is blind. In Figure 1 these are the 2 "skipped" nodes of rollout #1.
* A node that is **offline or silent**. It would not receive the command, and it would turn a perfectly good rollout into a "timeout failure".

Such nodes are deferred to the next wave and reported as `skipped` if they are still ineligible at the end.

**What the live demo showed.** Against 12 simulated nodes (2 of them degrading into ALARM):

| Rollout | Firmware | Outcome |
|---|---|---|
| #1 | good build (5 % random failure rate) | **completed** wave by wave: 10 confirmed, 2 skipped (machines in ALARM), 0 failed |
| #2 | bad build (70 % failure rate) | **halted** after the canary wave, where 1 of 3 nodes failed (33 % > 20 %); the rest of the fleet was never touched |

The controller is a pure state machine driven by `tick(now_ms)` and `on_event(...)`, so all of these situations (timeouts, late confirmations, aborts, nodes going into ALARM in the middle of a rollout) are covered by tests that run in milliseconds.

## 7. Storage on a small edge device

A gateway on a Raspberry Pi with an SD card must not grow without bound, and it should not wear out the card either. The store keeps two tiers in SQLite:

* **raw records** for 48 hours (`SG_RAW_RETENTION_H`), for drilling into a recent event;
* **hourly roll-ups** (count, mean and max of the health index and RMS, and the worst state of the hour) for 365 days (`SG_ROLLUP_RETENTION_D`), for long-term trends.

To see why the roll-up tier matters, imagine 50 nodes all in ALARM, publishing every 2 seconds. That is 2.2 million raw rows a day. A whole year of hourly roll-ups for the same fleet is 438 000 rows. The database runs in WAL mode, so writes are sequential (kinder to flash) and the dashboard can read while ingestion writes. Sequence gaps are stored in their own table, so a chart can show *where* data is missing instead of interpolating across it.

## 8. HTTP API and live dashboard

| Method | Path | Purpose |
|---|---|---|
| GET | `/healthz` | Liveness probe (also used by the Docker health check) |
| GET | `/api/overview` | Fleet summary, open alert count, storage statistics |
| GET | `/api/devices` | Every node with liveness, state, firmware version and a sparkline |
| GET | `/api/devices/{dev}/history?hours=6&rollup=false` | Raw or hourly history for one node |
| GET | `/api/alerts` | Open alerts and recently closed ones |
| POST | `/api/alerts/{id}/ack` | Acknowledge an alert |
| GET | `/api/rollouts` | All rollouts with per-node progress |
| POST | `/api/rollouts` | Start a rollout (`url`, `version`, optional `waves`, `max_failure_ratio`, `wave_timeout_s`, `soak_s`, `devices`) |
| POST | `/api/rollouts/{id}/abort` | Stop a rollout by hand |
| GET | `/api/stream` | Server-Sent Events: telemetry, alerts, rollout progress as they happen |

Interactive documentation is generated by FastAPI at `/docs`. The dashboard is plain HTML, CSS and JavaScript with no build step and no framework: it loads a snapshot from the REST API, then updates itself from the SSE stream. Server-Sent Events were chosen over WebSockets because the traffic only goes one way, from gateway to browser, and SSE reconnects by itself after a network blip. If a proxy blocks streaming, `?nostream=1` switches the page to polling and shows a "polling" badge.

## 9. Getting started

### 9.1 One command, with Docker

```bash
docker compose up --build
# then open http://localhost:8080
```

This starts three containers: a Mosquitto broker, the gateway, and a simulator with 12 virtual nodes, 2 of which develop a bearing fault over a few minutes. After about a minute you should see machines go from `commissioning` to `normal`, and the two degrading ones move to `warning` and then `alarm`.

Then try a rollout from another terminal:

```bash
# a good build: watch it go wave by wave, skipping the ALARM machines
curl -X POST localhost:8080/api/rollouts -H 'content-type: application/json' \
     -d '{"url": "https://fw.example/vs-1.1.0.bin", "version": "1.1.0", "soak_s": 10}'

# a bad build (the simulator fails any URL containing "bad" 70 % of the time):
# watch the gateway halt it after the canary wave
curl -X POST localhost:8080/api/rollouts -H 'content-type: application/json' \
     -d '{"url": "https://fw.example/vs-1.2.0-bad.bin", "version": "1.2.0", "soak_s": 10}'
```

### 9.2 Without Docker

```bash
python -m venv .venv && . .venv/bin/activate
pip install -e ".[dev]"
mosquitto -p 1883 &                                    # any MQTT broker works
python -m gateway &                                    # http://localhost:8080
python simulator/fleet_sim.py --nodes 12 --degrade 2 --dropouts
```

### 9.3 With real VibeSentinel nodes

Point the nodes' MQTT URI (in `menuconfig`, see the VibeSentinel README) at the broker, and leave the simulator out. Nodes appear on the dashboard as soon as they publish their `online` status.

### 9.4 Configuration

All settings come from environment variables, which keeps the container image identical across sites.

| Variable | Default | Meaning |
|---|---|---|
| `SG_MQTT_HOST` / `SG_MQTT_PORT` | `localhost` / `1883` | Broker address |
| `SG_MQTT_USERNAME` / `SG_MQTT_PASSWORD` | unset | Broker credentials |
| `SG_TOPIC_PREFIX` | `vibesentinel` | First level of every topic |
| `SG_DB_PATH` | `sentinel.db` | SQLite file (`/data/sentinel.db` in Docker) |
| `SG_HTTP_HOST` / `SG_HTTP_PORT` | `0.0.0.0` / `8080` | Dashboard and API |
| `SG_HEARTBEAT_TIMEOUT_S` | `1200` | Silence after which a node is reported `silent` |
| `SG_RAW_RETENTION_H` | `48` | Raw record retention |
| `SG_ROLLUP_RETENTION_D` | `365` | Hourly roll-up retention |
| `SG_GAP_ALERT_THRESHOLD` | `5` | Missing records that raise a `data_loss` alert |

## 10. Testing strategy

| Layer | What is checked | How |
|---|---|---|
| Ingestion | duplicates, gaps, resets, clock repair, malformed payloads | `test_ingest.py`, table-driven |
| Rollouts | wave sizing, halt threshold, timeouts, soak, interlocks, abort | `test_rollout.py`, fake clock |
| Alerts | de-duplication, auto-resolve, acknowledge | `test_alerts.py` |
| Core scenarios | whole stories: boot, outage, gap, ALARM, reboot without Last Will, rollout during ALARM | `test_service.py`, fake clock, recorded commands |
| HTTP | endpoints, validation errors, starting and aborting rollouts | `test_api.py`, FastAPI test client |
| End to end | a real Mosquitto broker, the real MQTT bridge, the simulator, a full rollout to 4 nodes | `test_integration_mqtt.py` (skipped if `mosquitto` is not installed) |

Current numbers: **57 test cases, 92 % line coverage, `ruff` clean, `mypy --strict` clean.** CI runs all of this on Python 3.11 and 3.12, then builds the Docker image and checks that the gateway starts and answers `/healthz` even with no broker reachable (it keeps retrying the broker with exponential back-off instead of crashing).

```bash
ruff check . && mypy && pytest --cov=gateway
```

## 11. Design decisions and trade-offs

* **A pure core with injected time.** It costs a little ceremony (every component takes `now_ms`), and it buys instant, deterministic tests for situations that would otherwise need minutes of waiting, such as a 600-second wave timeout.
* **SQLite rather than a time-series database.** InfluxDB or TimescaleDB would scale further, but they add a server to run and to keep alive on a small edge box. For tens to a few hundred nodes, SQLite in WAL mode with roll-ups is simpler and survives power cuts well. The `Store` class is the only place that knows SQL, so swapping it later is contained.
* **Asyncio, one process.** MQTT, HTTP and the periodic housekeeping share one event loop. There is no message queue between them, because at this scale it would add failure modes without adding capacity.
* **Fail closed on rollouts.** A node that does not answer counts as a failure, not as a success. The cost is an occasional halted rollout that a human has to look at; the alternative is a fleet that quietly runs a broken build.
* **No front-end framework.** About 130 lines of plain JavaScript are enough for this dashboard, and they will still run in ten years without a dependency upgrade.

## 12. Limitations and future work

* **Security of the demo stack.** The bundled broker accepts anonymous clients on a private Docker network, which is acceptable for a demo but not for a plant. Production use needs TLS on port 8883 with per-device credentials or client certificates, and authentication on the HTTP API, which is currently open.
* **One gateway, no high availability.** If the gateway's box dies, nodes keep buffering (they have store-and-forward), but nobody watches the fleet until it returns.
* **The firmware URL is trusted as given.** Firmware authenticity is enforced on the node (signed images, see ironboot), not by the gateway. The gateway could additionally check the image's signature before starting a rollout and refuse unsigned builds early.
* **Rollouts are not persisted** across a gateway restart; an interrupted rollout must be restarted by hand.
* Possible extensions: a Prometheus `/metrics` endpoint, notification hooks (e-mail, Slack, a PLC output), and forwarding hourly roll-ups to a cloud store for cross-site comparison.

## 13. Repository layout

```
gateway/              the service
  ingest.py           validation, sequence tracking, clock repair
  fleet.py            device registry and liveness
  alerts.py           alert rules and de-duplication
  rollout.py          staged OTA state machine
  store.py            SQLite time series, roll-ups, retention
  service.py          the core, gluing the components together
  mqtt.py  api.py     network adapters (MQTT bridge, REST + SSE)
  bus.py  config.py  models.py  __main__.py
dashboard/            index.html, style.css, app.js (no build step)
simulator/fleet_sim.py  virtual fleet speaking the VibeSentinel MQTT protocol
tests/                unit, scenario, API and end-to-end tests
deploy/mosquitto.conf broker configuration for the demo stack
docs/dashboard.png    screenshot from a live run
Dockerfile  docker-compose.yml  pyproject.toml
```

## License

MIT, see [LICENSE](LICENSE).
