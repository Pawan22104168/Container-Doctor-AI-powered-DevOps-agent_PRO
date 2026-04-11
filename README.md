# 🩺 Container Doctor PRO

### AI-Powered DevOps Agent for Real-Time Container Monitoring, Diagnosis & Self-Healing

[![License: MIT](https://img.shields.io/badge/License-MIT-emerald.svg)](https://opensource.org/licenses/MIT)
[![Docker Support](https://img.shields.io/badge/Docker-Supported-blue.svg)](https://www.docker.com/)
[![AI Engine](https://img.shields.io/badge/AI-Gemini%20%7C%20Ollama-blueviolet.svg)](https://deepmind.google/technologies/gemini/)
[![PostgreSQL](https://img.shields.io/badge/Database-PostgreSQL%2016-blue.svg)](https://www.postgresql.org/)
[![Python](https://img.shields.io/badge/Python-3.10+-green.svg)](https://python.org)
[![Slack Integration](https://img.shields.io/badge/Slack-Interactive-4A154B.svg)](https://api.slack.com/)

**Container Doctor PRO** is a resilient, enterprise-grade DevOps agent designed for modern infrastructure. It combines real-time telemetry, advanced AI diagnostics (Google Gemini / Local Ollama), persistent PostgreSQL storage with emergency failover, interactive Slack self-healing, and a premium glassmorphism Mission Control dashboard — ensuring your containers are healthy and your downtime is zero.

> **📖 Inspired by**: [Docker Container Doctor](https://www.freecodecamp.org/news/docker-container-doctor-how-i-built-an-ai-agent-that-monitors-and-fixes-my-containers/) by Balajee Asish Brahmandam on freeCodeCamp. Our PRO Edition substantially extends the original concept with [15+ new features](#-original-vs-pro-edition-comparison).

---

## 📑 Table of Contents

- [System Architecture & Topology](#-1-system-architecture--topology)
- [Core PRO Features (Deep Dive)](#-2-core-pro-features-deep-dive)
- [Visual Gallery & Screenshots](#-3-visual-gallery--screenshots)
- [Zero-to-Done Installation](#-4-zero-to-done-installation)
- [Environment Configuration (.env Master Guide)](#-5-environment-configuration-env-master-guide)
- [Docker Compose & Service Map](#-6-docker-compose--service-map)
- [Slack & ngrok Interactivity Guide](#-7-slack--ngrok-interactivity-guide)
- [Operational Command Mastery (Makefile)](#-8-operational-command-mastery-the-makefile-protocol)
- [API Endpoints Reference](#-9-api-endpoints-reference)
- [Data Reporting & Exporting](#-10-data-reporting--exporting)
- [Original vs PRO Edition Comparison](#-11-original-vs-pro-edition-comparison)
- [Project Structure](#-12-project-structure)
- [Security Considerations](#-13-security-considerations)
- [Troubleshooting & FAQs](#-14-troubleshooting--faqs)
- [What's Next / Roadmap](#-15-whats-next--roadmap)
- [Credits & References](#-16-credits--references)

---

## 🏛️ 1. System Architecture & Topology

The PRO Edition is built as a **highly-available, distributed monitoring stack**. It doesn't just watch containers — it _understands_ them.

### 🔌 Component Ecosystem

The stack consists of **7 interconnected services**, all orchestrated via a single `docker-compose.yaml`:

| # | Service | Container Name | Role | Port |
|---|---------|---------------|------|------|
| 1 | **Container Doctor** (The Brain) | `container_doctor` | Core Python engine: Docker SDK, Flask dashboard, AI diagnostics, Sync Manager | `8080` |
| 2 | **PostgreSQL 15** (The Vault) | `db` | Persistent storage for health history, diagnoses & settings | `5432` |
| 3 | **Data Gateway API** | `api` | Secondary Flask API for structured data access & third-party integration | `5000` |
| 4 | **pgAdmin 4** (Management UI) | `pgadmin` | Visual database explorer for PostgreSQL | `5050` |
| 5 | **Nginx** (Sample Web) | `web` | Sample monitored web container | `80` |
| 6 | **Flask App** (Sample API) | `app` | Sample monitored application container | — |
| 7 | **PostgreSQL** (Sample DB) | `db` | Also serves as a sample monitored database | — |

### 📐 Logical Architecture Diagram

```mermaid
graph TD
    subgraph "🖥️ Docker Host"
        Socket["/var/run/docker.sock"]
    end

    subgraph "🩺 Doctor Engine Container"
        Agent["Doctor Agent<br/>(Python + Flask)"]
        Dashboard["Mission Control<br/>(Glassmorphism UI)"]
        Sync["Sync Manager<br/>(DB Failover Thread)"]
        Monitor["Monitor Loop<br/>(Background Thread)"]
    end

    subgraph "🤖 AI Engines"
        Gemini["Google Gemini 2.0<br/>(Cloud AI)"]
        Ollama["Local Ollama<br/>(Llama3 / Offline)"]
    end

    subgraph "💾 Persistence Layer"
        Postgres[("PostgreSQL 15<br/>(Primary Store)")]
        JSON["doctor_state.json<br/>(Emergency Fallback)"]
    end

    subgraph "🔔 External Integrations"
        Slack["Slack API<br/>(Webhooks + Interactivity)"]
        Ngrok["ngrok Tunnel<br/>(Secure Bridge)"]
    end

    subgraph "📦 Monitored Containers"
        Web["web (nginx)"]
        API["api (flask)"]
        DB["db (postgres)"]
    end

    Socket -- "Events & Logs" --> Monitor
    Monitor -- "Error Context" --> Agent
    Agent -- "Structured Prompt" --> Gemini
    Agent -- "Structured Prompt" --> Ollama
    Gemini -- "JSON Diagnosis" --> Agent
    Ollama -- "JSON Diagnosis" --> Agent
    Agent -- "Severity Alerts" --> Slack
    Slack -- "User Action (Approve/Ignore)" --> Ngrok
    Ngrok -- "Callbacks to /slack/interact" --> Agent
    Agent -- "Save Records" --> Sync
    Sync -- "SQL INSERT" --> Postgres
    Sync -- "Fallback Write" --> JSON
    Agent -- "Render UI" --> Dashboard
    Dashboard -- "REST API" --> Agent
```

### 🔄 End-to-End Healing Flow

```mermaid
sequenceDiagram
    participant M as Monitor Loop
    participant D as Docker SDK
    participant AI as AI Engine (Gemini/Ollama)
    participant DB as PostgreSQL
    participant S as Slack
    participant U as Engineer

    loop Every 30 seconds
        M->>D: Fetch logs (last 100 lines)
        D-->>M: Raw container logs
        M->>M: detect_errors() - Pattern scan
        alt Errors found & is_new_error()
            M->>AI: Structured diagnosis prompt
            AI-->>M: JSON response (root_cause, severity, fix)
            M->>DB: save_diagnosis() record
            alt DB unavailable
                M->>M: Fallback to doctor_state.json
            end
            M->>S: send_slack_alert() with action buttons
            alt AUTO_FIX_MODE == "AUTO" && severity == "high"
                M->>D: container.restart(timeout=30)
            else AUTO_FIX_MODE == "MANUAL"
                S->>U: Show 🚀 Approve Fix / ❌ Ignore buttons
                U->>S: Click "Approve Fix"
                S->>M: POST /slack/interact
                M->>D: perform_restart()
            end
        end
    end
```

---

## 💎 2. Core PRO Features (Deep Dive)

### 🧠 Intelligent Root Cause Analysis
Unlike traditional monitors that only alert on "Down" status, the Doctor reads the **last 100 lines of logs** and sends them to an AI engine with the detected error patterns. The AI returns a structured JSON diagnosis containing:
- **Root Cause**: _"Connection pool exhausted. Default pool size is 5, but app has 8+ concurrent workers."_
- **Severity**: `high` / `medium` / `low`
- **Suggested Fix**: Step-by-step remediation instructions
- **Auto-Restart Safety**: Whether it's safe to restart without data corruption
- **Estimated Impact**: _"API requests will queue and timeout. Users will see 503 errors within 2-3 minutes."_
- **Config Suggestions**: Specific environment variable changes
- **Recurring Assessment**: Whether the issue will happen again without a config change

### 🔀 Dual AI Engine with Automatic Failover
The PRO Edition supports **two AI providers** with live switching:
| Provider | When to Use | Cost |
|----------|-------------|------|
| **Google Gemini** (`gemma-3-27b-it`, `gemini-2.0-flash`) | Cloud analysis, deep reasoning, complex multi-service errors | Free tier available |
| **Local Ollama** (`llama3`, any model) | Air-gapped environments, zero API costs, privacy-first | Free (local compute) |

When Gemini hits a rate limit or quota, the agent **automatically falls back to Ollama** and displays a visual `⚠️ Fallback to Ollama` badge on the dashboard. You can also toggle between engines live from the UI toggle switch.

### 💾 The Sync Manager (Resiliency Engine)
If the primary PostgreSQL database crashes, the Agent **doesn't lose data**:
1. It immediately switches to **Emergency Local Storage** (`data/doctor_state.json`)
2. All new diagnoses are cached locally with timestamps
3. A background **Sync Manager** thread polls the database every 10 seconds
4. Once PostgreSQL is back online, all cached records are **automatically pushed** to the database
5. The state file is cleaned up after successful sync

### 🔍 Emerald-Path Socket Discovery
Developed specifically for complex environments (Fedora, RHEL, Silverblue, Podman bridges), the agent uses a **Multi-Path Discovery** algorithm:

```python
discovery_strategies = [
    docker.from_env(),                                              # Standard SDK
    DockerClient(base_url='unix:///var/run/docker.sock'),          # Direct socket
    DockerClient(base_url='unix:///host/var/run/docker.sock'),     # Bind-mounted host
    DockerClient(base_url='tcp://host.docker.internal:2375'),      # TCP fallback
]
```

Each strategy is tried sequentially with a UID/socket audit logged at boot. If all fail, the agent enters **restricted monitoring mode** with a dashboard warning.

### 🛡️ Per-Container Safety Policies
Unlike the original project's global `AUTO_FIX=true/false`, the PRO Edition supports **fine-grained policies per container**:

```bash
DOCTOR_POLICIES=db:NEVER_RESTART,web:AUTO_RESTART,api:MANUAL
```

| Policy | Behavior |
|--------|----------|
| `NEVER_RESTART` | The agent will **never** restart this container, even if the AI says it's safe. Perfect for databases. |
| `AUTO_RESTART` | Automatically restart on high-severity issues when `AUTO_FIX_MODE=AUTO`. |
| `MANUAL` | Default. Sends Slack alert and waits for human approval via button click or dashboard auth. |

### 🔎 Auto-Discovery Mode
Set `TARGET_CONTAINERS=*` and the Doctor automatically discovers and monitors **all running containers** on the host, excluding itself and containers labeled with `container-doctor.ignore=true`.

### 📊 Structured JSON Logging
All internal agent logs use a structured JSON format for machine parsing:
```json
{
    "timestamp": "2026-04-05 16:33:08",
    "level": "WARNING",
    "message": "Errors detected in web: ['error', 'connection refused']",
    "module": "container_doctor"
}
```

### 🔐 Authorized Action (Human-in-the-Loop)
Every repair action on the dashboard requires entering the `DASHBOARD_PASSWORD`. This prevents unauthorized restarts in shared team environments:

1. Engineer clicks **🔧 REPAIR (Apply Fix)**
2. Browser prompts: _"Authorized Action Required:"_
3. Password is validated server-side at `/dashboard/action`
4. Only upon successful auth is `perform_restart()` called

---

## 🎨 3. Visual Gallery & Screenshots

### 📊 Mission Control Dashboard
**What it does:** The primary glassmorphism console that acts as the nerve center for Container Doctor PRO. It tracks live metrics, active incidents, and overall system health. 
**Why it's there:** DevOps engineers need a single pane of glass to instantly assess the state of their infrastructure. Instead of digging through terminal logs, this dashboard aggregates real-time telemetry (CPU, RAM, Network I/O) natively alongside active tracked containers and provides an instantaneous visual "Health Score".
![Dashboard](docs/new%20screenshots/Screenshot%20From%202026-04-11%2012-00-30.png)

### 🚨 Live AI Diagnosis Card
**What it does:** Displays an interactive incident card when an error is detected, outlining the Root Cause, Severity, and Suggested Fix generated by the AI (Gemini or Ollama).
**Why it's there:** Reduces mean time to resolution (MTTR) by translating raw, cryptic Docker container error logs into plain English. It arms the engineer with the exact steps to remediate an anomaly and provides a one-click **REPAIR** button to automatically execute the recovery protocol.
![Live Diagnosis](docs/new%20screenshots/Screenshot%20From%202026-04-11%2012-00-31.png)

### 🤖 Interactive Incident Copilot
**What it does:** A built-in chat interface that ties directly into the active event logs and container context, allowing engineers to query the AI orchestrator dynamically.
**Why it's there:** Sometimes a suggested fix isn't enough context. The Copilot permits conversational debugging ("How do I apply this config manually?" or "Why did the connection pool fail?"), acting as a senior DevOps partner observing the outage in real-time.
![Incident Copilot](docs/new%20screenshots/Screenshot%20From%202026-04-11%2012-00-46.png)

### 📦 Containers Panel with Filtering
**What it does:** A high-speed, live-rendered modal window listing all host containers tracked by the system, equipped with search and status dropdown filters.
**Why it's there:** When dealing with swarms of microservices, distinguishing between active services and successfully exited batch jobs can be noisy. This panel allows operators to swiftly isolate "Running" vs "Offline/Error" services without touching the command line.
![Containers Panel](docs/new%20screenshots/Screenshot%20From%202026-04-11%2012-01-47.png)

### 🕒 History Archive Modal
**What it does:** A searchable archive storing all historical, resolved, and dismissed incidents. 
**Why it's there:** Maintains a clean "Zero-Inbox" philosophy on the main dashboard for active alerts, while preserving a permanent, queryable history for post-mortem analysis and compliance audits. You can search by Incident ID or container name.
![History Archive Modal](docs/new%20screenshots/Screenshot%20From%202026-04-11%2012-02-38.png)

### ⚙️ Dynamic Provider & Model Settings
**What it does:** Provides a comprehensive dropdown interface directly on the dashboard where you can actively choose and hot-swap between different cloud models (like `gemini-1.5-pro` vs `gemini-2.5-flash`) and local models (like `llama3` or `mistral`). 
**Why it's there:** We built this so you can perform real-time **diagnosis comparison** between different AI models right then and there. It allows you to experiment with telemetry analysis latency and diagnosis accuracy without ever needing to touch the `.env` file or restart the server. If Gemini hits an API limit, you can instantly toggle the active provider to Ollama and keep your debugging session alive.
![Provider Settings](docs/new%20screenshots/Screenshot%20From%202026-04-11%2012-03-41.png)

### 📋 Detailed Diagnosis View with Config Suggestions
**What it does:** Expands the AI diagnosis to reveal deeper technical guidance, including specific architectural improvements or configuration variable changes.
**Why it's there:** Focuses on prevention. Rather than just clicking 'Restart', this view surfaces the exact environment or configuration structure changes (like "Implement Connection Pooling") needed to permanently defeat the root cause.
![Detailed Diagnosis with Config Suggestions](docs/assets/Screenshot%20From%202026-04-05%2016-33-08.png)

### 🔐 Multi-Step Authorization — Password Prompt
**What it does:** Intercepts any automated or manual repair action request via the dashboard and mandates an administrative password (default: `admin123`).
**Why it's there:** Represents a critical security gate ensuring that only verified team members can execute destructive restarts or modifications on infrastructure, enforcing compliance in shared deployment environments.
![Authorized Action Required — Password Prompt](docs/new%20screenshots/Screenshot%20From%202026-04-11%2012-03-14.png)

### ✅ Successful Repair Confirmation
**What it does:** Offers immediate confirmation that the target container has received the restart signal successfully via the Docker socket.
**Why it's there:** Closes the loop. The engineer knows the system is back online and the self-healing command authenticated properly.
![Repair Success — Container Restarted](docs/assets/Screenshot%20From%202026-04-05%2016-33-55.png)

### 💬 Slack Integration — Live Alerts Channel
**What it does:** Pushes rich, formatted telemetry regarding the live incident to an external Slack channel, mapping root causes and impact assessments automatically.
**Why it's there:** Modern DevOps happens asynchronously. Engineers on pager duty are notified immediately wherever they are, without having to monitor the Mission Control dashboard physically.
![Slack Alerts — Live Diagnosis Feed](docs/new screenshots/slack_alerts.png)

### 🎁 Incident Bundle Inspector
**What it does:** Renders a raw JSON readout of the diagnosis event, the container telemetry array (CPU/RAM at time of fault), and the literal prompt sent to the LLM.
**Why it's there:** Extreme observability. Prevents LLM "black-box" scenarios by letting administrators verify exactly what data was injected into the AI and what structural constraints were returned. Essential for prompt-engineering validation.
![Incident Bundle](docs/new%20screenshots/Screenshot%20From%202026-04-11%2012-11-00.png)

---

## ⚡ 4. Zero-to-Done Installation

### Prerequisites
- **Docker** (v20+) & **Docker Compose** (v2+)
- **Git**
- **make** (standard on Linux/macOS)
- _Optional_: [Ollama](https://ollama.com) for local AI (no cloud costs)
- _Optional_: [ngrok](https://ngrok.com) for Slack interactive buttons

### Step 1: Clone & Enter
```bash
git clone https://github.com/Pawan22104168/Container-Doctor-AI-powered-DevOps-agent.git
cd container-doctor
```

### Step 2: Configure Environment
Copy the example configuration and add your API keys:
```bash
cp .env.example .env   # Or create .env manually
nano .env              # Edit with your credentials
```

> See [Section 5](#-5-environment-configuration-env-master-guide) for the complete variable reference.

### Step 3: Launch the Full Stack
```bash
# Build and start all 7 services in detached mode
sudo docker compose up --build -d
```

This runs `sudo docker compose up --build -d`, which:
1. Builds the custom `container_doctor` image from the Dockerfile
2. Builds the `api` image from `./api/Dockerfile`
3. Pulls `nginx:latest`, `postgres:15`, and `dpage/pgadmin4:latest`
4. Starts all containers with health checks and restart policies
5. Waits for PostgreSQL to be healthy before starting the Doctor

### Step 4: Verify the Stack
```bash
# Check the Doctor's own heartbeat
curl http://localhost:8080/api/health

# Expected output:
# {"docker": true, "db": true, "ollama": false, "gemini": true}
```

### Step 5: Open the Dashboard
Navigate to **http://localhost:8080** in your browser. You should see the Mission Control dashboard with live telemetry.

### Step 6: Run the Audit (Optional)
```bash
# Verify Docker socket permissions and agent connectivity
ls -la /var/run/docker.sock
sudo docker logs container_doctor | tail -n 50
```

---

## ⚙️ 5. Environment Configuration (.env Master Guide)

The `.env` file is your complete control panel. Every behavior of the Doctor can be tuned here.

### AI Configuration

| Variable | Default | Description |
|----------|---------|-------------|
| `AI_PROVIDER` | `GEMINI` | Primary AI engine: `GEMINI` (cloud) or `OLLAMA` (local) |
| `GEMINI_API_KEY` | _(required for Gemini)_ | Your Google API key from [aistudio.google.com](https://aistudio.google.com/app/apikey) |
| `GEMINI_MODEL` | `gemini-2.0-flash` | Gemini model to use. Also supports `gemma-3-27b-it` |
| `OLLAMA_BASE_URL` | `http://host.docker.internal:11434` | URL of your local Ollama server |
| `OLLAMA_MODEL` | `llama3` | Ollama model name |

### Monitoring Configuration

| Variable | Default | Description |
|----------|---------|-------------|
| `TARGET_CONTAINERS` | `*` | Comma-separated container names, or `*` for auto-discovery |
| `CHECK_INTERVAL` | `30` | Seconds between monitoring cycles |
| `LOG_LINES` | `50` | Number of log lines to fetch per container per cycle |
| `AUTO_FIX_MODE` | `MANUAL` | `AUTO` (auto-restart on high severity) or `MANUAL` (human approval) |
| `MAX_DIAGNOSES_PER_HOUR` | `20` | Rate limit for AI API calls per hour |
| `DOCTOR_POLICIES` | `db:NEVER_RESTART` | Per-container restart policies (comma-separated `name:POLICY`) |
| `STATE_FILE` | `/app/data/doctor_state.json` | Path for emergency failover state file |
| `DASHBOARD_PASSWORD` | `admin123` | Password required for repair actions on the dashboard |

### Slack Configuration

| Variable | Default | Description |
|----------|---------|-------------|
| `SLACK_WEBHOOK_URL` | _(empty = disabled)_ | Incoming webhook URL for your Slack channel |

### PostgreSQL Configuration

| Variable | Default | Description |
|----------|---------|-------------|
| `POSTGRES_USER` | `postgres` | Database username |
| `POSTGRES_PASSWORD` | `postgres123` | Database password |
| `POSTGRES_DB` | `dockerdb` | Database name |

### pgAdmin Configuration

| Variable | Default | Description |
|----------|---------|-------------|
| `PGADMIN_EMAIL` | _(your email)_ | Login email for pgAdmin web UI |
| `PGADMIN_PASSWORD` | _(your password)_ | Login password for pgAdmin |

### Example `.env` File

```bash
# ── AI Engine ─────────────────────────────────────
AI_PROVIDER=GEMINI
GEMINI_API_KEY=AIzaSy...your-key-here
GEMINI_MODEL=gemma-3-27b-it

# ── Monitoring ────────────────────────────────────
TARGET_CONTAINERS=*
CHECK_INTERVAL=30
LOG_LINES=50
AUTO_FIX_MODE=MANUAL
MAX_DIAGNOSES_PER_HOUR=20
DOCTOR_POLICIES=db:NEVER_RESTART,web:AUTO_RESTART
STATE_FILE=/app/data/doctor_state.json
DASHBOARD_PASSWORD=your-secure-password

# ── Slack ─────────────────────────────────────────
SLACK_WEBHOOK_URL=https://hooks.slack.com/services/YOUR/WEBHOOK/URL

# ── Local AI (Ollama) ─────────────────────────────
OLLAMA_BASE_URL=http://host.docker.internal:11434
OLLAMA_MODEL=llama3

# ── PostgreSQL ────────────────────────────────────
POSTGRES_USER=pawan
POSTGRES_PASSWORD=pawan123
POSTGRES_DB=dockerdb

# ── pgAdmin ───────────────────────────────────────
PGADMIN_EMAIL=admin@example.com
PGADMIN_PASSWORD=admin123
```

---

## 🐳 6. Docker Compose & Service Map

### Full Service Topology

```yaml
services:
  container_doctor:    # The Brain — AI monitoring engine + Dashboard
    build: .
    ports: ["8080:8080"]
    volumes:
      - /var/run/docker.sock:/var/run/docker.sock:z   # Docker access
      - ./data:/app/data                                # State persistence
    depends_on:
      db: { condition: service_healthy }

  db:                  # PostgreSQL 15 — Persistent storage
    image: postgres:15
    ports: ["5432:5432"]
    healthcheck: pg_isready

  api:                 # Data Gateway — REST API for third-party tools
    build: ./api
    ports: ["5000:5000"]
    depends_on:
      db: { condition: service_healthy }

  pgadmin:             # pgAdmin 4 — Visual DB explorer
    image: dpage/pgadmin4:latest
    ports: ["5050:80"]

  web:                 # Nginx — Sample monitored web server
    image: nginx:latest
    ports: ["80:80"]
```

### Port Map Quick Reference

| Service | URL | Purpose |
|---------|-----|---------|
| **Dashboard** | `http://localhost:8080` | Mission Control UI |
| **Health API** | `http://localhost:8080/health` | Agent health check |
| **Stats API** | `http://localhost:8080/api/stats` | Real-time telemetry JSON |
| **History API** | `http://localhost:8080/history` | Diagnosis history JSON |
| **Diagnostics API** | `http://localhost:8080/api/diag` | Host-level diagnostics |
| **Export API** | `http://localhost:8080/api/export` | Download health report |
| **Data Gateway** | `http://localhost:5000` | Third-party data access |
| **pgAdmin** | `http://localhost:5050` | Database management UI |
| **Nginx (Sample)** | `http://localhost:80` | Sample monitored app |

### Dockerfile

```dockerfile
FROM python:3.10-slim
WORKDIR /app
RUN apt-get update && apt-get install -y curl && rm -rf /var/lib/apt/lists/*
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY container_doctor.py .
EXPOSE 8080
CMD ["python", "-u", "container_doctor.py"]
```

### Dependencies (`requirements.txt`)

```
docker>=7.0.0
requests>=2.31.0
urllib3<2.0.0         # Pinned to avoid "http+docker protocol not supported" error
psycopg2-binary
google-genai
python-dotenv
Flask
pytz
pyngrok
```

---

## 💬 7. Slack & ngrok Interactivity Guide

This is the most advanced feature of the PRO Edition — **interactive healing via Slack buttons**.

### How It Works

```mermaid
sequenceDiagram
    participant Doc as Container Doctor
    participant Slack as Slack Channel
    participant Eng as Engineer
    participant ngrok as ngrok Tunnel

    Doc->>Slack: POST webhook (alert with buttons)
    Slack->>Eng: Display: 🚀 Approve Fix / ❌ Ignore
    Eng->>Slack: Click "🚀 Approve Fix"
    Slack->>ngrok: POST {action: approve_fix, container: web}
    ngrok->>Doc: Forward to /slack/interact
    Doc->>Doc: perform_restart("web")
    Doc->>Slack: Update message: "✅ Fix Applied by @engineer"
```

### Step-by-Step Setup

#### 1. Create the Slack App
1. Visit [api.slack.com/apps](https://api.slack.com/apps)
2. Click **Create New App** → **From Scratch**
3. Name it: `Container Doctor PRO`
4. Select your workspace

#### 2. Configure Incoming Webhooks (Alerts)
1. Navigate to **Incoming Webhooks** in the sidebar
2. Toggle **Activate Incoming Webhooks** → **ON**
3. Click **Add New Webhook to Workspace**
4. Select your `#devops` channel
5. Copy the webhook URL into your `.env`:
   ```bash
   SLACK_WEBHOOK_URL=https://hooks.slack.com/services/T.../B.../xxx
   ```

#### 3. Configure Interactivity (Healing Buttons)
1. Navigate to **Interactivity & Shortcuts** in the sidebar
2. Toggle **Interactivity** → **ON**
3. The **Request URL** field needs your publicly accessible endpoint (see Step 4)

#### 4. The ngrok Bridge
Since the Doctor runs on your local machine, Slack needs a public URL to send button callbacks. You'll need to run ngrok:

```bash
# Start the secure tunnel
ngrok http 8080
```

Expected output:
```
Forwarding    https://abc123.ngrok-free.app -> http://localhost:8080
```

#### 5. Complete the Connection
1. Copy your ngrok URL: `https://abc123.ngrok-free.app`
2. Append `/slack/interact`: `https://abc123.ngrok-free.app/slack/interact`
3. Paste this as the **Request URL** in Slack's Interactivity settings
4. Click **Save Changes** — Slack should say "URL Verified ✅"

#### 6. Test the Full Flow
```bash
# Inject a test error into the web container
sudo docker exec web /bin/sh -c "echo 'ERROR: test failure' > /proc/1/fd/2"

# Watch the Doctor detect it and send a Slack alert
sudo docker logs container_doctor -f
```

Within ~30 seconds, you should receive a Slack alert with **🚀 Approve Fix** and **❌ Ignore** buttons.

---

## 🔌 9. API Endpoints Reference

The Container Doctor exposes a complete REST API:

### Dashboard & UI

| Method | Endpoint | Description |
|--------|----------|-------------|
| `GET` | `/` | Renders the Mission Control dashboard (HTML) |
| `POST` | `/dashboard/action` | Execute a repair action (requires `password` in JSON body) |
| `POST` | `/dashboard/settings` | Switch AI provider (sends `{provider: "GEMINI"}` or `{provider: "OLLAMA"}`) |

### Data APIs

| Method | Endpoint | Description | Response |
|--------|----------|-------------|----------|
| `GET` | `/health` | Agent health status | `{"status":"ok","docker":true,"postgres":true,"mode":"MANUAL","ai_provider":"GEMINI"}` |
| `GET` | `/api/health` | Detailed component status | `{"docker":true,"db":true,"ollama":false,"gemini":true}` |
| `GET` | `/api/stats` | Real-time system telemetry | CPU, RAM, Network, container list, health score, health history |
| `GET` | `/history` | Last 50 diagnosis records | Array of diagnosis objects with timestamps |
| `GET` | `/api/diag` | Host-level diagnostics | Hostname, env vars, socket check, internet check, Ollama reachability |
| `GET` | `/api/export` | Download health report | `health_report.txt` file download |

### Slack Webhook

| Method | Endpoint | Description |
|--------|----------|-------------|
| `POST` | `/slack/interact` | Receives Slack interactive button callbacks (approve/ignore actions) |

### Example API Calls

```bash
# Check if all systems are green
curl http://localhost:8080/api/health | jq .

# Get real-time telemetry
curl http://localhost:8080/api/stats | jq .system

# Fetch diagnosis history
curl http://localhost:8080/history | jq '.[0]'

# Run host diagnostics
curl http://localhost:8080/api/diag | jq .

# Download health report
curl -O http://localhost:8080/api/export

# Switch AI provider to Ollama
curl -X POST http://localhost:8080/dashboard/settings \
  -H "Content-Type: application/json" \
  -d '{"provider": "OLLAMA"}'

# Repair a container (requires password)
curl -X POST http://localhost:8080/dashboard/action \
  -H "Content-Type: application/json" \
  -d '{"container": "web", "action": "repair", "password": "admin123"}'
```

---

## 💾 10. Data Reporting & Exporting

### Dashboard Viewing
The main dashboard at `http://localhost:8080` shows the **5 most recent diagnoses** with full details. Click **🕒 History** in the sidebar to open the **Remediation Logs** modal showing the complete incident timeline.

### Export Report
- **Action**: Click the **💾 EXPORT REPORT** button in the dashboard header (or `GET /api/export`)
- **Output**: Downloads `health_report.txt` — a formatted, timestamped record of all incidents

```
========================================
🩺 CONTAINER DOCTOR PRO - HEALTH REPORT
Generated At: 2026-04-05 16:33:08 IST
========================================

[2026-04-05T16:33:08.123+05:30]
Container: web
Root Cause: Database connection failure
Severity: HIGH
Suggested Fix: Verify database credentials and network connectivity...
----------------------------------------
```

### Database Access
For advanced queries, use **pgAdmin** at `http://localhost:5050`:
- **Email**: Your `PGADMIN_EMAIL` from `.env`
- **Password**: Your `PGADMIN_PASSWORD` from `.env`
- **Server**: `db` | Port: `5432` | Database: `dockerdb`

The `diagnoses` table schema:
```sql
CREATE TABLE diagnoses (
    id                 SERIAL PRIMARY KEY,
    container          TEXT,
    timestamp          TIMESTAMPTZ,
    root_cause         TEXT,
    severity           TEXT,
    suggested_fix      TEXT,
    auto_restart_safe  BOOLEAN,
    estimated_impact   TEXT,
    config_suggestions JSONB,
    likely_recurring   BOOLEAN
);
```

---

## 🔄 11. Original vs PRO Edition Comparison

Our PRO Edition was **inspired by** the excellent [freeCodeCamp Docker Container Doctor article](https://www.freecodecamp.org/news/docker-container-doctor-how-i-built-an-ai-agent-that-monitors-and-fixes-my-containers/) by Balajee Asish Brahmandam. We took the core concept and substantially extended it into a **production-grade monitoring platform**:

| Feature | 🔵 Original (freeCodeCamp) | 🟢 PRO Edition (This Project) |
|---------|---------------------------|-------------------------------|
| **AI Provider** | Claude (Anthropic) only | **Dual AI**: Google Gemini + Local Ollama with auto-failover |
| **AI Switching** | Hardcoded, requires code change | **Live UI toggle** — switch engines from the dashboard with one click |
| **Database** | None (in-memory only) | **PostgreSQL 15** with persistent storage across restarts |
| **Data Failover** | ❌ Data lost on crash | **Sync Manager** — automatic failover to JSON + background re-sync |
| **Dashboard** | Simple `/health` JSON endpoint | **Full glassmorphism Mission Control** — real-time CPU, RAM, Network, health chart |
| **Container Discovery** | Manual list in `.env` | **Auto-discovery** (`TARGET_CONTAINERS=*`) with label-based exclusion |
| **Restart Policies** | Global `AUTO_FIX=true/false` | **Per-container policies**: `NEVER_RESTART`, `AUTO_RESTART`, `MANUAL` |
| **Authorization** | None | **Password-protected** repair actions on dashboard |
| **Slack Integration** | Outbound alerts only | **Interactive buttons**: Approve Fix / Ignore with user attribution |
| **Slack Tunnel** | Manual ngrok setup | **`make ngrok`** — one command tunnel setup |
| **Logging** | Basic Python logging | **Structured JSON logging** for machine parsing |
| **Socket Discovery** | Single `docker.from_env()` | **Multi-path discovery** — 4 strategies for complex environments |
| **Docker Compose** | Basic 4-service setup | **7-service stack** with health checks, pgAdmin, Data Gateway API |
| **Export** | ❌ No export capability | **💾 EXPORT REPORT** — downloadable `health_report.txt` |
| **Database UI** | ❌ None | **pgAdmin 4** — visual database explorer on port 5050 |
| **Health History** | ❌ No historical tracking | **SVG health chart** — 10-point rolling score in sidebar |
| **Settings Persistence** | ❌ None | **Database-backed settings** — AI provider choice persists across restarts |
| **Diagnostics Endpoint** | ❌ None | **`/api/diag`** — hostname, socket check, internet, Ollama reachability |
| **Error Deduplication** | Hash last 200 chars | Hash **error pattern tuples** + 5-min cooldown to prevent duplicate alerts |
| **Timezone** | UTC | **IST-aware** timestamps throughout the system |

### Key Architectural Improvements

1. **From in-memory to persistent**: The original stored everything in Python dictionaries. Our PRO Edition uses PostgreSQL with a failover mechanism — zero data loss even during database outages.

2. **From single AI to dual AI with failover**: The original was locked to Claude. Our PRO Edition supports Gemini and Ollama, switches automatically on rate limits, and lets you toggle live from the UI.

3. **From CLI to Mission Control**: The original had a JSON health endpoint. Our PRO Edition has a full premium dashboard with real-time telemetry, health charts, interactive diagnosis cards, and one-click repair.

4. **From global to granular**: The original had a single `AUTO_FIX=true` flag. Our PRO Edition supports per-container policies, preventing dangerous database restarts while allowing safe web server restarts.

5. **From alerts to interactions**: The original sent one-way Slack alerts. Our PRO Edition adds interactive buttons — engineers can approve or ignore fixes directly from Slack with full user attribution.

---

## 📁 12. Project Structure

```
container-doctor/
├── container_doctor.py      # 🧠 Core engine (876 lines) — monitoring, AI, dashboard, APIs
├── docker-compose.yaml      # 🐳 7-service orchestration with health checks
├── Dockerfile               # 📦 Python 3.10-slim with curl for health checks
├── requirements.txt         # 📋 Python dependencies (pinned urllib3)
├── .env                     # 🔐 Environment configuration (gitignored)
├── .gitignore               # 🚫 Excludes .env, data/, venv/, __pycache__/
├── DOCTOR_PRO_MANUAL.md     # 📖 Phase-by-phase operational manual
├── README.md                # 📄 This file — comprehensive documentation
├── api/                     # 🔌 Data Gateway API service
│   ├── app.py               # Flask REST API for third-party data access
│   ├── Dockerfile           # API container build
│   └── requirements.txt     # API-specific dependencies
├── data/                    # 💾 Persistent state directory (gitignored)
│   └── doctor_state.json    # Emergency failover state file
└── docs/
    └── assets/              # 🎨 Screenshots and visual documentation
        ├── Screenshot *.png # Dashboard, diagnosis, auth, Slack screenshots
```

---

## 🔒 13. Security Considerations

### Docker Socket Access
Mounting `/var/run/docker.sock` gives the Container Doctor **root-equivalent access** to the Docker daemon. Mitigation:
- The agent runs in `privileged: true` + `user: root` mode (required for socket access on SELinux-enabled systems like Fedora)
- The `:z` flag on the socket volume handles SELinux relabeling
- The agent only **reads logs** and **restarts containers** — it never `exec`s into containers, pulls images, or modifies volumes

### Credential Security
- The `.env` file is **gitignored** — API keys never enter version control
- `DASHBOARD_PASSWORD` is required for all repair actions
- Slack webhook URLs are server-side only — never exposed to the browser

### Network Isolation
- The dashboard is only exposed on `localhost:8080` by default
- In production, place it behind a reverse proxy with authentication
- ngrok tunnels are **outbound-only** from your machine

### Recommended Production Hardening
```bash
# 1. Use a strong dashboard password
DASHBOARD_PASSWORD=your-32-char-random-string

# 2. Restrict Docker socket access
# Consider docker-socket-proxy for fine-grained API control

# 3. Enable HTTPS for the dashboard
# Place behind nginx with Let's Encrypt SSL

# 4. Rotate API keys regularly
# Gemini keys should be rotated monthly
```

---

## 🆘 14. Troubleshooting & FAQs

### Common Issues

| Problem | Solution |
|---------|----------|
| `"http+docker protocol not supported"` | ✅ Already fixed! `requirements.txt` pins `urllib3<2.0.0` |
| Database not connecting | Check `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` match in `.env`. Agent auto-reconnects. |
| Dashboard shows `--` for all stats | Wait 10-30 seconds for the first telemetry cycle. Check `make logs` for errors. |
| Gemini rate limit hit | The agent **auto-falls back to Ollama**. You'll see `⚠️ Fallback to Ollama` on the dashboard. |
| Ollama not reachable | Ensure Ollama is running on the host with `OLLAMA_HOST=0.0.0.0`. Check `curl http://localhost:11434/api/tags` |
| Docker socket permission denied | Run `make diag` to check UID and socket permissions. The container runs as root with SELinux `:z` flag. |
| Slack buttons not working | Ensure ngrok is running (`make ngrok`) and the `/slack/interact` URL is pasted in Slack interactivity settings. |
| pgAdmin can't connect to DB | Use hostname `db`, port `5432`, username/password from `.env`. |
| Agent keeps restarting DB container | Set `DOCTOR_POLICIES=db:NEVER_RESTART` in `.env`. This is the default. |
| Health report is empty | No incidents have been detected yet. Run `make test-error` to generate a test incident. |

### Diagnostic Commands

```bash
# Full system audit
ls -la /var/run/docker.sock
sudo docker logs container_doctor | tail -n 50

# Check all component connectivity
curl http://localhost:8080/api/health
# Expected: {"docker":true,"db":true,"ollama":false,"gemini":true}

# Watch AI reasoning live
sudo docker logs container_doctor -f

# Check Docker socket permissions
ls -la /var/run/docker.sock
# Expected: srw-rw---- 1 root docker 0 ... /var/run/docker.sock

# Test database directly
sudo docker exec -it db psql -U pawan -d dockerdb -c "SELECT count(*) FROM diagnoses;"

# Check pgAdmin
open http://localhost:5050

# Inject test error
sudo docker exec web /bin/sh -c "echo 'ERROR: test failure' > /proc/1/fd/2"

# Check if containers are running
sudo docker compose ps
```

---

## 🔮 15. What's Next / Roadmap

- [ ] **Multi-host monitoring** — Watch containers across multiple Docker hosts via SSH or Docker Swarm
- [ ] **Prometheus metrics export** — Expose `/metrics` endpoint for Grafana dashboards
- [ ] **Custom fix actions** — Beyond restart: scale, rollback, env var patching
- [ ] **Learning mode** — Run in observe-only mode to build trust before enabling auto-fix
- [ ] **Per-container AI models** — Use cheap local models for simple errors, cloud models for complex traces
- [ ] **Alert fatigue management** — Smart notification grouping and severity escalation
- [ ] **Container resource limits** — Auto-suggest memory/CPU limits based on historical usage
- [ ] **Kubernetes support** — Extend monitoring to K8s pods and deployments

---

## 🙏 16. Credits & References

### Inspiration
This project was inspired by the excellent article:

> **[Docker Container Doctor: How I Built an AI Agent That Monitors and Fixes My Containers](https://www.freecodecamp.org/news/docker-container-doctor-how-i-built-an-ai-agent-that-monitors-and-fixes-my-containers/)**  
> by **Balajee Asish Brahmandam** on freeCodeCamp (March 2026)

The original article demonstrated a Python agent using Claude API, basic error detection, and Slack notifications. Our PRO Edition evolved this concept into a **production-grade, enterprise-ready platform** with:
- Dual AI engines with automatic failover
- PostgreSQL persistence with emergency sync
- Premium glassmorphism Mission Control dashboard
- Per-container safety policies
- Interactive Slack healing buttons
- Multi-path Docker socket discovery
- Structured JSON logging
- Comprehensive API layer

### Technologies Used

| Technology | Purpose |
|-----------|---------|
| [Python 3.10](https://python.org) | Core agent language |
| [Flask](https://flask.palletsprojects.com/) | Dashboard & REST API |
| [Docker SDK for Python](https://docker-py.readthedocs.io/) | Container management |
| [Google GenAI (Gemini)](https://ai.google.dev/) | Cloud AI diagnostics |
| [Ollama](https://ollama.com/) | Local AI diagnostics |
| [PostgreSQL 15](https://postgresql.org) | Persistent data storage |
| [pgAdmin 4](https://www.pgadmin.org/) | Database management UI |
| [Slack API](https://api.slack.com/) | Alerts & interactive buttons |
| [ngrok](https://ngrok.com/) | Secure tunnel for Slack callbacks |
| [TailwindCSS (CDN)](https://tailwindcss.com/) | Dashboard styling |
| [Outfit (Google Fonts)](https://fonts.google.com/specimen/Outfit) | Premium typography |

---

<p align="center">
  <strong>🩺 Container Doctor PRO</strong> — <em>Engineering Resilience through AI.</em>
  <br><br>
  <a href="https://opensource.org/licenses/MIT">MIT License</a> •
  Built with ❤️ for the DevOps community
</p>
