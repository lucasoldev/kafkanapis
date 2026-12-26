# Kafka n APIs

[![Python](https://img.shields.io/badge/Python-3.12-blue.svg)](https://www.python.org/)
[![Kafka](https://img.shields.io/badge/Apache%20Kafka-4.1.1-231F20.svg)](https://kafka.apache.org/)

**Streaming Pi-hole DNS events, Public API data, and Localhost Random Data through Kafka**

`Kafka n APIs` ingests data from **five independent sources** into Apache Kafka topics, where **five independent consumers** process, correlate, and act on these event streams.

---

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Project Structure](#project-structure)
- [Windows control panel](#windows-control-panel)
- [Features](#features)
- [Tech Stack](#tech-stack)
- [Getting Started](#getting-started)
- [Configuration](#configuration)
- [Usage](#usage)
- [Roadmap](#roadmap)

---

## Overview

> "Kafka n APIs is a data pipeline that integrates multiple data sources into a single Kafka bus, allowing independent consumers to process information in real-time."

| Source | Description |
|--------|-------------|
| **Pi-hole (local)** | Tails `/var/log/pihole/pihole.log` from a **systemd service on a Raspberry Pi** |
| **Pi-hole (API logs)** | Polls `/api/logs/dnsmasq`, `/logs/ftl`, `/logs/webserver` |
| **Pi-hole (API)** | Fetches `/network/devices`, `/stats/top_clients`, `/stats/upstreams`, `/info/ftl`, `/queries` |
| **Public APIs** | External data from multiple free test APIs. See the [APIS_REFERENCE.md](APIS_REFERENCE.md) file for the full list. |
| **Faker Data Generator** | Synthetic data (people, companies, random text) generated directly with `Faker` library |

From there, **five independent consumers** subscribe to these topics and process the data:

1. **Consumer 1** – processes DNS logs (local file)
2. **Consumer 2** – processes API logs (dnsmasq, ftl, webserver)
3. **Consumer 3** – processes metrics and system data
4. **Consumer 4** – processes external data (public APIs)
5. **Consumer 5** – processes synthetic data (Faker)

---

## Architecture

![Architecture Diagram](mermaid-diagrams/architecture.png)

## 🎨 **Legend**

| Color | Component | Description |
|-------|-----------|-------------|
| 🔵 Light Blue | 🌐 Internet | External public APIs |
| 🟣 Light Purple | 🖥️ Raspberry Pi | Raspberry Pi running the producer service |
| 🟡 Light Orange | Pi-hole Server | Pi-hole server with local logs and API |
| 🟢 Light Green | Producer Service | Systemd service running the Pi-hole log producer |
| 🟡 Light Yellow | 🖥️ Your Windows PC | Your local computer |
| 🟢 Teal | 🐍 Python Application | Python code with consumers, producers, services and `Faker` data generation |
| 🟠 Orange | 📦 Kafka Cluster (KRaft) | Kafka cluster running in Docker (no Zookeeper) |
| 🔵 Dark Blue | 🗄️ PostgreSQL | Database for persistence |
| 🟢 Light Green | 🖥️ Kafka UI | Kafka UI for visual monitoring and management |

---

## Project Structure

```
kafkanapis/
├── .env
├── akhq-config.yml
├── APIS_REFERENCE.md
├── PROJECT_COMMANDS.txt
├── config.py
├── docker-compose.yml
├── faker_packages.json
├── mermaid-diagrams/
│   ├── architecture-code.mmd
│   ├── architecture.png
│   └── workflow.png
├── raspberry-files/
│   ├── .env
│   ├── config.py
│   ├── producer.py
│   └── requirements.txt
├── README.md
├── requirements.txt
├── requirements-gui.txt
├── scripts/
│   ├── __init__.py
│   ├── insert_public_apis.py
│   ├── prepare_faker_topics.py
│   └── prepare_pipeline_topics.py
├── src/
│   ├── __init__.py
│   ├── control_panel.py
│   ├── panel_worker.py
│   ├── faker_topics.py
│   ├── pipeline_topics.py
│   ├── consumers/
│   │   ├── __init__.py
│   │   ├── consumer_1_logs.py
│   │   ├── consumer_2_api_logs.py
│   │   ├── consumer_3_api_ideas.py
│   │   ├── consumer_4_public_apis.py
│   │   ├── consumer_5_faker.py
│   │   ├── processing.py
│   │   └── test_consumer.py
│   └── producers/
│       ├── __init__.py
│       ├── delivery.py
│       ├── producer_2_api_logs.py
│       ├── producer_3_api_ideas.py
│       ├── producer_4_public_apis.py
│       └── producer_5_faker.py
├── tests/
│   ├── __init__.py
│   ├── test_control_panel.py
│   ├── test_contracts.py
│   ├── test_faker_reliability.py
│   ├── test_pipeline_reliability.py
│   ├── test.py
│   ├── test_pihole_ideas_api.py
│   ├── test_pihole_log_api.py
│   ├── test_pihole_log_reader.py
│   └── pyqt-test.py
```

### 🗂️ Raspberry Pi Directory 

**On the actual Raspberry Pi, the files should be located at:**

```
/home/pi/kafka-pihole-producer/
├── .env
├── config.py
├── producer.py
├── venv/
└── /etc/systemd/system/kafka-pihole-producer.service
```


### 📄 **Main Files Breakdown**

### **Producers (src/producers/)**

| File | Description |
|---------|-----------|
| `producer_2_api_logs.py` | Polls Pi-hole API logs (`/logs/dnsmasq`, `/logs/ftl`, `/logs/webserver`) |
| `producer_3_api_ideas.py` | Fetches data from Pi-hole API endpoints (`/network/devices`, `/stats/top_clients`, `/stats/upstreams`, `/info/ftl`, `/queries`) |
| `producer_4_public_apis.py` | Fetches data from public APIs |
| `producer_5_faker.py` | Generates synthetic data using the `Faker` library |

### **Consumers (src/consumers/)**

| File | Description |
|---------|-----------|
| `consumer_1_logs.py` | Subscribes to `pi-hole.logs.file` (local logs) |
| `consumer_2_api_logs.py` | Subscribes to `pi-hole.logs.api.*` (API logs) |
| `consumer_3_api_ideas.py` | Subscribes to `pi-hole.ideas.*` (metrics) |
| `consumer_4_public_apis.py` | Subscribes to `PUBLIC_APIS_TOPIC` (default `public-apis.results`) |
| `consumer_5_faker.py` | Subscribes to `fake-data.*` topics (Faker data) |


---

## Windows control panel

The optional PyQt6 panel manages four local producers and five local consumers. It starts with all nine rows stopped and makes no network requests on launch. The Raspberry Pi file producer stays on the device.

![Windows control panel running Faker and Public APIs with synthetic data](docs/specs/005-graphical-interface/control-panel.png)

### Install and launch from PowerShell

Use native Windows Python 3.13 and open PowerShell in the repository root. Keep the Windows environment separate from a WSL virtual environment. These commands work without activating a shell script.

```powershell
py -3.13 -m venv .venv-win
.\.venv-win\Scripts\python.exe -m pip install -r requirements-gui.txt
.\.venv-win\Scripts\python.exe -m pip check
if (!(Test-Path .env)) { Copy-Item .env-example .env }
.\.venv-win\Scripts\python.exe -m src.control_panel
```

For subsequent launches, run just the last command. The panel starts every module with the same interpreter and project root. The old `tests/pyqt-test.py` entry point opens the same panel.

### Run without Pi-hole

- **Offline smoke test** — Check **Test** on the Faker producer and click **Start**. Generated data appears in the process log without Kafka or PostgreSQL. Use **Restart** and **Stop** to check the controls.
- **Faker** — Follow [Getting Started](#getting-started) for Kafka, PostgreSQL and the Faker database. Run `.\.venv-win\Scripts\python.exe -m scripts.prepare_faker_topics`.
- **Public APIs** — Prepare the [flow 4 database and catalog](#sql-for-flows-14) and run `.\.venv-win\Scripts\python.exe -m scripts.prepare_pipeline_topics`. Public requests require internet access. Topic preparation uses Kafka and does not contact Pi-hole. Preserve the current `PUBLIC_APIS_TOPIC` in an existing installation.
- For either live flow, leave **Test** unchecked and start the consumer before its producer. The panel leaves Docker, database setup and topic preparation under your control. Leave the Pi-hole rows stopped when the device is offline.

**Test** passes `--test` to that row. Preview consumers read Kafka in separate groups without SQL writes or offset commits. Public APIs still reads its PostgreSQL catalog and makes HTTP requests. Pi-hole producers can still use HTTP or SSH.

### Process ownership and logs

**Start** launches one instance per row in this window. **Running** reports a live process and does not guarantee that its dependencies are healthy. **Failed** allows a new attempt. The log identifies each module, output channel and exit code. It keeps up to 2,000 lines in memory and trims large bursts. **Clear** only clears the display.

**Stop** requests the same cleanup path as Ctrl+C. **Restart** waits for exit before starting another instance. Closing the window cancels pending restarts and stops all processes started here. An unresponsive process gets 15 seconds before forced shutdown, which can leave a message unconfirmed. The panel never adopts processes started elsewhere. Avoid running the same producer in another console if you want a single source.

Run the panel tests from PowerShell with disposable processes and no external services.

```powershell
.\.venv-win\Scripts\python.exe -m pytest -q tests/test_control_panel.py
```

---

## Features

| Category | Feature |
|----------|---------|
| **Pi-hole Integration** | ✅ DNS logs via local file (real-time) from a **Raspberry Pi systemd service** |
|  | ✅ DNS logs via API (remote access) |
|  | ✅ Metrics: devices, top clients, upstreams, FTL, system, queries |
| **External APIs** | ✅ Multiple public APIs fetched as Kafka events |
| **Synthetic Data** | ✅ `Faker` library used directly for data generation |
| **Consumers** | ✅ **5 independent consumers** for parallel processing |
|              | ✅ Logs, API logs, Metrics, External data, and Synthetic data separation |
| **Kafka** | ✅ Configurable topics, consumer groups, and partitioning |
| **Deployment** | ✅ Designed for local development with Docker Compose |
| **Future Ready** | ✅ Extensible architecture for new data sources |

---

## Tech Stack

| Layer          | Technology |
|----------------|------------|
| **Messaging**  | [Apache Kafka](https://kafka.apache.org/) |
| **Producers**  | `confluent_kafka` locally and `kafka-python` on the Raspberry Pi |
| **Consumers**  | Python with `confluent_kafka` |
| **HTTP**       | [`requests`](https://docs.python-requests.org/) |
| **APIs**       | [Pi-hole](https://pi-hole.net/), External data from multiple free test APIs. See the [APIS_REFERENCE.md](APIS_REFERENCE.md) file for the full list. |
| **Data**       | [`pandas`](https://pandas.pydata.org/) |
| **Database**   | [PostgreSQL](https://www.postgresql.org/) + [`psycopg2-binary`](https://www.psycopg.org/) |
| **Config**     | [`python-dotenv`](https://github.com/theskumar/python-dotenv) |
| **Containers** | [Docker](https://www.docker.com/) + [Docker Compose](https://docs.docker.com/compose/) |
| **Dev tools**  | [`venv`](https://docs.python.org/3/library/venv.html), [`Faker`](https://faker.readthedocs.io/) |

---

## Getting Started

Run **Faker → Kafka → PostgreSQL** with Python 3.12, Docker Engine and Compose v2 or later. This flow generates synthetic events locally. Pi-hole, SSH and the GUI are optional.

### 1. Prepare the host

Run all local commands from the repository root. Start with a fresh clone and an unused Docker environment. Compose uses fixed container names and a persistent PostgreSQL volume. Check for conflicts before starting it. The sample credentials and plaintext ports are for isolated development.

```bash
python -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip check
cp .env-example .env
python -m pytest -q tests/test_contracts.py tests/test_faker_reliability.py tests/test_pipeline_reliability.py
docker compose config --quiet
```

On PowerShell, activate with `\.venv\Scripts\Activate.ps1` and copy with `Copy-Item .env-example .env`. Keep an existing `.env` and merge changes manually. Compose and Python both read this file. Keep credentials private.

### 2. Start Kafka and PostgreSQL

```bash
docker compose up -d kafka postgres
docker compose exec postgres pg_isready -U postgres
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --list
python -c "from confluent_kafka.admin import AdminClient; from config import config; print(AdminClient({'bootstrap.servers': config.KAFKA_BOOTSTRAP}).list_topics(timeout=10).brokers)"
```

Wait for PostgreSQL to accept connections and both Kafka commands to succeed. An empty topic list is fine. The host should see `localhost:9092`. Create the application database once, using the sample user and `FAKER_DB` value below.

```bash
docker compose exec postgres createdb -U postgres faker
```

### 3. Follow an event

Activate the virtual environment in each terminal. Prepare all ten topics, then start the consumer. It creates ten package tables and the `faker_processed_events` table in `faker` if missing.

```bash
python -m scripts.prepare_faker_topics
python -m src.consumers.consumer_5_faker
```

In a second terminal run the producer. Every five seconds it picks a package from [faker_packages.json](faker_packages.json) and sends a JSON event.

```bash
python -m src.producers.producer_5_faker
```

After the consumer reports a message, match its `fake-data.<package>` topic to `faker_<package>`. For example, after `fake-data.person`, compare the name, email and phone with the generated event. The consumer maps `phone_number` to `phone` and `cellphone_number` to `cellphone`. For a different first event, substitute its table in the first query.

```bash
docker compose exec postgres psql -U postgres -d faker -c "SELECT * FROM faker_person ORDER BY id DESC LIMIT 1"
docker compose exec postgres psql -U postgres -d faker -c "SELECT name, email, phone, cellphone FROM faker_person ORDER BY id DESC LIMIT 1"
```

Stop each Python loop with Ctrl+C. On a disposable setup, `docker compose stop kafka postgres` stops the two services and retains their containers and data.

### How Faker handles interruptions

**Topics and partitions.** Each package in [faker_packages.json](faker_packages.json) has a lowercase `fake-data.<package>` topic. Kafka treats `fake_data_person` as a separate topic. The setup command leaves that topic and its history untouched. It creates only missing topics with one partition and one replica for this single-broker lab. A partition is an ordered log. There is no ordering guarantee across topics.

Run `python -m scripts.prepare_faker_topics` before starting either client. Repeating it is safe. It checks for partition leaders with a 10-second budget. If it fails, check the advertised address, broker availability and permissions before retrying. The Faker clients disable implicit topic creation.

**Delivery.** The producer queues an event and calls `poll()` to handle delivery reports between sends. A successful report means Kafka acknowledged the event. PostgreSQL persistence happens later. The request timeout is 3 seconds and the delivery timeout is 10 seconds per message, including retries. A full queue or delivery failure stops generation and returns a nonzero exit code. Ctrl+C allows up to 2 seconds for the final flush. Remaining messages are reported as unconfirmed and purged locally. An in-flight message might already have reached Kafka.

**Offsets and replay.** Kafka shares partitions among members of `faker-consumer-group`. The group stores the next offset to read for each partition. The consumer commits the database transaction first, then synchronously confirms that message's next offset. A failure stops the loop so a later message cannot skip the failed one. On restart, `earliest` selects the oldest available offset only when there is no valid committed offset.

The preview consumer (`--test`) joins `faker-preview` without writing rows or committing offsets. It can replay old events and still requires Kafka.

### Idempotent processing

The producer generates a UUID in `event_id` once per event. Keep that ID when retrying or republishing the event, even at a different offset. The Kafka message key still identifies the package. Two events with the same data and different IDs are independent. Reusing an ID for changed data leaves the first committed row unchanged.

For each record the consumer performs these steps.

1. Resolve the identity. A valid UUID maps to `uuid:<id>`. A message without `event_id` uses `kafka:<topic>:<partition>:<offset>`. An invalid or null ID stops processing and leaves the offset pending.
2. Insert the identity into `faker_processed_events` using its primary key and `ON CONFLICT DO NOTHING RETURNING`. Only a newly inserted key triggers a package insert. PostgreSQL commits both writes in one transaction. A failed insert rolls back the key as well.
3. Confirm the next Kafka offset after the SQL commit, including when PostgreSQL recognized a duplicate. If the consumer stops between commits, the next attempt finds the key and skips the package insert.

**Compatibility.** Existing rows stay untouched. Deduplication begins when an identity is first recorded. Legacy messages can be recognized at the same Kafka position, but republishing them at another offset gives them a new identity. The fallback assumes a stable cluster and topic history. Keep the identity table with its package data. It grows by one row per distinct event.

| Concept | What happens during a failure |
|---|---|
| At-most-once | Committing the offset before processing can skip an event if the consumer crashes before writing it. |
| At-least-once | Committing after processing allows a retained event to be delivered again after a crash. |
| Idempotency | Repeating the same operation has the same effect as applying it once. Here the event key prevents a second package row. |
| Exactly-once | Each event has exactly one committed effect within a defined boundary. This pipeline keeps Kafka and SQL commits separate. Its deduplication covers PostgreSQL rows for recorded identities and does not provide an atomic transaction across both systems. |

### Replay exercise for a disposable environment

Use a fresh, isolated broker and database with the sample names. Leave the random producer stopped. Prepare topics twice and start the normal consumer. In another terminal, run the console producer and enter one JSON line at a time.

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka:9092 --topic fake-data.person
```

1. Enter `{"package":"person","name":"A"}`. Use the checks below to wait for row A and `CURRENT-OFFSET` 1 on partition 0. Stop the consumer with Ctrl+C.
2. Enter `{"package":"person","name":"B","event_id":"fc7c85a4-3187-45b6-8df6-fcc02e43cd72"}`. Run `python -m src.consumers.consumer_5_faker --test` and stop it after B. Expect only A in SQL and offset 1.
3. Run `python -m pdb -m src.consumers.consumer_5_faker`. At the initial prompt enter `break insert_data` to stop inside the insert function. Continue with `c`. Quit with `q` before the insert. B remains pending.
4. Repeat the breakpoint run. This time enter `return` at the breakpoint to finish the SQL function, then `q` at its return before the Kafka commit. Expect A and B with offset 1.
5. Restart the normal consumer. B is replayed. Look for `Already processed` and verify that only A and B remain with offset 2.
6. Paste the same B line again. The offset advances to 3 and the table still has two rows. Change the final UUID digit to `3` and send it again. Expect three rows and offset 4.

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --group faker-consumer-group --describe
docker compose exec postgres psql -U postgres -d faker -c "SELECT id, name FROM faker_person ORDER BY id"
docker compose exec postgres psql -U postgres -d faker -c "SELECT event_key FROM faker_processed_events"
```

## Configuration

The backend uses `confluent_kafka` and `psycopg2-binary`. All local clients use `KAFKA_BOOTSTRAP`. PostgreSQL clients use localhost with `POSTGRES_PORT`, `POSTGRES_USER` and `POSTGRES_PASSWORD`. The SQL examples assume the names in [.env-example](.env-example). Substitute your configured names if they differ.

- **Host** — Set both `KAFKA_PORT=19092` and `KAFKA_BOOTSTRAP=localhost:19092` before startup to try another port. Repeat the two Kafka checks above. The host should see port 19092.
- **Containers** — Kafka advertises `kafka:9092` internally. Optional interfaces start with `docker compose up -d kafka-ui kafdrop akhq`. Open Kafka UI on port 8080, Kafdrop on 9000 or AKHQ on 8081. The pinned Kafdrop image targets amd64.
- **LAN** — For a remote producer, set `KAFKA_HOST_IP` to the broker host's reachable LAN address and use that address with `KAFKA_PORT` in both bootstrap settings. Restrict access to trusted clients. The advertised address does not restrict the interfaces Docker publishes on.

### Optional flows

| Flow | Topics | Source settings | Database setting |
|---|---|---|---|
| 1 · Log file | `PIHOLE_LOG_TOPIC` on the Pi must match local `PIHOLE_LOCAL_LOG_TOPIC` | Pi-side `PIHOLE_LOG_PATH`, readable by the service user | `PIHOLE_DB_LOCAL_LOGS` |
| 2 · API logs | Fixed prefix `pi-hole.logs.api.` with `dnsmasq`, `ftl`, `webserver` | `PIHOLE_BASE_URL` ending in `/api`, `PIHOLE_ADM_PWD` | `PIHOLE_DB_API_LOGS` |
| 3 · Metrics | Five shared `PIHOLE_IDEAS_TOPIC_*` values | `PIHOLE_DNS_URL` without `/api`, `PIHOLE_ADM_PWD`, `RASPBERRY_SSH_HOST`, `RASPBERRY_SSH_USER`, `RASPBERRY_SSH_PASSWORD` for uptime | `PIHOLE_DB_API_IDEAS` |
| 4 · Public APIs | `PUBLIC_APIS_TOPIC` | Internet access and a populated catalog | `DB_PUBLIC_APIS` |
| 5 · Faker | Ten `fake-data.*` topics | Local JSON file and Faker | `FAKER_DB` |

Flow 3 uses the same five configured names on both ends. Flow 2 ignores the old `PIHOLE_API_LOG_TOPIC` setting.

**Raspberry Pi only** — The file producer uses `kafka-python`. Its separate environment uses [raspberry-files/requirements.txt](raspberry-files/requirements.txt) and [raspberry-files/.env-example](raspberry-files/.env-example). Run `python producer.py` from that directory only when setting up a dedicated producer. Avoid running a second copy alongside systemd.

**Optional GUI** — See the [Windows control panel](#windows-control-panel) for native installation and per-process controls.

### Reliability for flows 1–4

From the repository root, configure the actual topic names in `.env` and start the broker. Run the following command before starting any external producer or consumer.

```bash
python -m scripts.prepare_pipeline_topics
```

This prepares ten topics (one file, three API logs, five metrics, one public results topic). It creates missing topics with one partition and one replica, then checks for leaders within a 10-second budget. Repeating the command leaves existing topics intact. Faker keeps its own preparation command. Prepare the SQL tables below, start the desired consumer, then start its producer using [PROJECT_COMMANDS.txt](PROJECT_COMMANDS.txt).

**Existing installations.** Set `PUBLIC_APIS_TOPIC=public_apis_results` if that is your current topic. New installations default to `public-apis.results`. The SQL table stays `public_apis_results` in both cases. Keep `PIHOLE_LOCAL_LOG_TOPIC` equal to the remote `PIHOLE_LOG_TOPIC`, including any legacy spelling. Changing a topic name does not move history or group offsets.

| Source | One event represents | Normal consumer group |
|---|---|---|
| Pi-hole file | One observed log line | `logs-consumer-group` |
| Pi-hole API logs | One entry from one endpoint | `api-logs-consumer-group` |
| Pi-hole API ideas | One snapshot, including every item in a list | `api-ideas-consumer-group` |
| Public APIs | One request result | `public-apis-consumer-group` |

Each consumer creates `processed_events` in its configured database and uses the same [identity rules as Faker](#idempotent-processing). The event key and all business rows commit together. For example, a failed second client in a top-clients snapshot rolls back the first client and the key. Only after SQL succeeds does the consumer commit the next Kafka offset, including on a recognized replay. If processing or offset confirmation fails, fix the cause and restart the same group. Preview groups append `-preview` and never open PostgreSQL or commit offsets.

**Collection limits.** API Logs advances the in-memory `nextID` of an endpoint only after the whole page is acknowledged in normal mode. A failed page can have partially delivered entries. A restart resets the source cursor. Reading a line again, fetching a page again or repeating a request creates new UUIDs. Deduplication protects Kafka replays and republications that retain the ID. It cannot recover events lost before Kafka acknowledged them.

**Timeouts.** Producers 2–4 use a 3-second Kafka request timeout, 10-second delivery timeout per event and up to 11 seconds to wait for batch reports after enqueueing. Queue or delivery errors stop the producer. Shutdown allows 2 seconds for outstanding messages and reports unconfirmed deliveries. HTTP requests have a 10-second timeout. SSH uses 5-second timeouts for connection, banner, authentication and command I/O. The file producer allows 5 seconds for Kafka metadata or queue space, 10 seconds for delivery and 2 seconds each for stopping `tail` and closing Kafka. These limits apply to individual operations.

**Validation boundaries.** Use synthetic logs, simulated HTTP and SSH responses and a disposable Kafka and PostgreSQL environment. To check recovery, interrupt after `persist` returns in `src/consumers/processing.py` and before the offset commit. Restart the same group and verify the business row count remains unchanged. A real Pi-hole is needed to verify authentication, pagination and response formats. File permissions, remote broker connectivity and SSH uptime require the Raspberry Pi. The local copy under `raspberry-files/` is independent of any deployed service.

### SQL for flows 1–4

Prepare only the flows you need. Run `docker compose exec postgres psql -U postgres -d postgres` and paste the relevant blocks into **psql** once on an empty instance. Use `\q` to exit.

```sql
-- Flow 1
CREATE DATABASE pihole_local_logs;
\connect pihole_local_logs
CREATE TABLE dns_logs (
    id SERIAL PRIMARY KEY, timestamp TIMESTAMP, client_ip TEXT, domain TEXT,
    raw TEXT, source TEXT, timestamp_epoch DOUBLE PRECISION
);

-- Flow 2
CREATE DATABASE pihole_api_logs;
\connect pihole_api_logs
CREATE TABLE api_logs (
    id SERIAL PRIMARY KEY, timestamp TIMESTAMP, message TEXT, prio TEXT, origin TEXT
);

-- Flow 3
CREATE DATABASE pihole_api_ideas;

-- Flow 4
CREATE DATABASE public_apis;
```

Consumer 3 creates its five metrics tables. Consumer 4 creates `public_apis_results`. Before running producer 4, initialize the separate catalog table in `DB_PUBLIC_APIS` from the repository root. Repeating the load skips existing endpoints. On a clean database both counts should remain 13.

```bash
python -m scripts.insert_public_apis
docker compose exec postgres psql -U postgres -d public_apis -c "SELECT count(*), count(DISTINCT get_endpoint) FROM public_apis"
```

## Usage

See [PROJECT_COMMANDS.txt](PROJECT_COMMANDS.txt) for the modules to launch in separate terminals.

**Offline checks** — Run `python -m pytest -q tests/test_contracts.py tests/test_faker_reliability.py tests/test_pipeline_reliability.py` alone. These tests cover subscriptions, SQL parameters, delivery failures and offset handling with simulated clients. Other scripts under `tests/` may contact live services. To preview synthetic data offline, run `python -m src.producers.producer_5_faker --test` and interrupt with Ctrl+C.

**Live checks** — All consumers with `--test` read Kafka using separate preview groups without writing to PostgreSQL or committing offsets. Producers with `--test` skip publishing. Producer 1 still tails a file, producers 2 and 3 call Pi-hole, producer 3 also uses SSH, and producer 4 reads PostgreSQL and calls external APIs. Use disposable resources for these checks.

---

## Roadmap

- [ ] WebSocket API for real-time dashboards
- [ ] Dead-letter queue for failed events
- [ ] Schema Registry and Avro support
- [ ] Metrics export (Prometheus)
- [ ] Kubernetes manifests

---

## 👋 See You Around

Thanks for stopping by. I hope this project gave you a little spark.

---

### ⭐️ If you liked it

If you found this project helpful or interesting, please consider giving it a **star** on GitHub.  
It’s a simple gesture that means a lot and helps others discover it.

---

### 📬 Let's connect

- **Questions?** – Open an issue
- **Ideas?** – Start a discussion
- **Want to share what you built?** – Tag me or send a message

---

**Go build something awesome.** 🚀

---
