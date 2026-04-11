import os
import json
import pytz
import time
import docker
import requests
import logging
import re
from datetime import datetime, timezone, timedelta
from flask import Flask, jsonify, request
from threading import Thread
from collections import defaultdict
import psycopg2
from psycopg2 import extras
from google import genai
from dotenv import load_dotenv

# --- Load Environment ---
load_dotenv()

# --- Configuration & Globals ---
AI_PROVIDER = os.getenv("AI_PROVIDER", "GEMINI")
GEMINI_API_KEY = os.getenv("GEMINI_API_KEY")
OLLAMA_BASE_URL = os.getenv("OLLAMA_BASE_URL", "http://host.docker.internal:11434")
OLLAMA_MODEL = os.getenv("OLLAMA_MODEL", "llama3")
GEMINI_TIMEOUT_SECONDS = int(os.getenv("GEMINI_TIMEOUT_SECONDS", "45"))
OLLAMA_TIMEOUT_SECONDS = int(os.getenv("OLLAMA_TIMEOUT_SECONDS", "90"))
AI_RETRY_COUNT = int(os.getenv("AI_RETRY_COUNT", "2"))
AI_RETRY_BACKOFF_SECONDS = float(os.getenv("AI_RETRY_BACKOFF_SECONDS", "2"))
MAX_DIAGNOSES_PER_HOUR = int(os.getenv("MAX_DIAGNOSES_PER_HOUR", "20"))
AI_ROUTING_MODE = os.getenv("AI_ROUTING_MODE", "MANUAL")
CHECK_INTERVAL = int(os.getenv("CHECK_INTERVAL", "30"))
AUTO_FIX_MODE = os.getenv("AUTO_FIX_MODE", "MANUAL")
DASHBOARD_PASSWORD = os.getenv("DASHBOARD_PASSWORD", "admin123")
SLACK_WEBHOOK = os.getenv("SLACK_WEBHOOK_URL")
MAX_DIAGNOSES = int(os.getenv("MAX_DIAGNOSES", "50"))
LOG_LINES = int(os.getenv("LOG_LINES", "100"))
TARGET_CONTAINERS_RAW = os.getenv("TARGET_CONTAINERS", "*")
GEMINI_MODEL_NAME = os.getenv("GEMINI_MODEL", "gemini-2.0-flash")
DOCTOR_POLICIES_RAW = os.getenv("DOCTOR_POLICIES", "db:NEVER_RESTART")
DOCTOR_POLICIES = dict(p.split(":") for p in DOCTOR_POLICIES_RAW.split(",") if ":" in p)
DIAGNOSIS_COOLDOWN_MINUTES = 5

# --- Postgres Config ---
PG_USER = os.getenv("POSTGRES_USER", "pawan")
PG_PASS = os.getenv("POSTGRES_PASSWORD", "pawan123")
PG_DB = os.getenv("POSTGRES_DB", "dockerdb")
PG_HOST = os.getenv("PG_HOST", "db")
PG_PORT = os.getenv("PG_PORT", "5432")

# --- State & Telemetry ---
FALLBACK_MODE = False
FAILOVER_FILE = os.getenv("STATE_FILE", "/app/data/doctor_state.json")
IST = pytz.timezone('Asia/Kolkata')
docker_client_cache = None
health_history = [100, 100, 100, 100, 100, 100, 100, 100, 100, 100]
diagnosis_timestamps = []

# Initialize Gemini Client
gemini_client = None
if GEMINI_API_KEY:
    try:
        gemini_client = genai.Client(api_key=GEMINI_API_KEY)
    except: pass

last_error_hashes = {}
fix_history = defaultdict(list)
state = {"last_error_hashes": {}, "pending_sync": []}

def load_state():
    global state, last_error_hashes
    if os.path.exists(FAILOVER_FILE):
        try:
            with open(FAILOVER_FILE, "r") as f:
                state.update(json.load(f))
                last_error_hashes = state.get("last_error_hashes", {})
                logger.info(f"Loaded state from {FAILOVER_FILE}")
        except Exception as e:
            logger.error(f"Failed to load state: {e}")

def save_state():
    try:
        state["last_error_hashes"] = last_error_hashes
        with open(FAILOVER_FILE, "w") as f:
            json.dump(state, f)
    except Exception as e:
        logger.error(f"Failed to save state: {e}")

def sync_manager():
    """Background task to sync pending records to Postgres when it's back up."""
    while True:
        if state["pending_sync"]:
            conn = get_db_connection()
            if conn:
                try:
                    logger.info(f"Syncing {len(state['pending_sync'])} records to Postgres...")
                    to_sync = state["pending_sync"][:]
                    for rec in to_sync:
                        # Attempt to save each record
                        # Logic similar to save_diagnosis but without re-adding to pending
                        d = rec["diagnosis"]
                        with conn:
                            with conn.cursor() as cur:
                                cur.execute('''
                                    INSERT INTO diagnoses (
                                        container, timestamp, root_cause, severity, suggested_fix, auto_restart_safe,
                                        estimated_impact, config_suggestions, likely_recurring, provider_used,
                                        model_used, latency_ms, fallback_used, diag_status, diag_error,
                                        cpu_at_detection, mem_at_detection_mb, net_rx_at_detection_mb, net_tx_at_detection_mb
                                    )
                                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                                ''', (
                                    rec["container"], rec["timestamp"], d.get("root_cause"), d.get("severity"), d.get("suggested_fix"),
                                    d.get("auto_restart_safe", False), d.get("estimated_impact", ""), json.dumps(d.get("config_suggestions", [])),
                                    d.get("likely_recurring", False), rec.get("provider_used"), rec.get("model_used"), rec.get("latency_ms"),
                                    rec.get("fallback_used", False), rec.get("diag_status", "success"), rec.get("diag_error"),
                                    rec.get("cpu_at_detection"), rec.get("mem_at_detection_mb"), rec.get("net_rx_at_detection_mb"), rec.get("net_tx_at_detection_mb")
                                ))
                        state["pending_sync"].remove(rec)
                    save_state()
                    conn.close()
                except Exception as e:
                    logger.error(f"Sync failed: {e}")
        time.sleep(10)

app = Flask(__name__)
# --- Logger Setup ---
class JsonFormatter(logging.Formatter):
    def format(self, record):
        log_entry = {
            "timestamp": self.formatTime(record, self.datefmt),
            "level": record.levelname,
            "message": record.getMessage(),
            "module": record.module
        }
        return json.dumps(log_entry)
import sys
print(">>> [BOOTUP] Container Doctor PRO Engine starting...")
sys.stdout.flush()

logger = logging.getLogger("container-doctor")
logger.setLevel(logging.INFO)
handler = logging.StreamHandler()
handler.setFormatter(JsonFormatter())
logger.addHandler(handler)

def get_ist_now():
    return datetime.now(IST)

def get_db_connection():
    try:
        return psycopg2.connect(dbname=PG_DB, user=PG_USER, password=PG_PASS, host=PG_HOST, port=PG_PORT, connect_timeout=3)
    except: return None

def rate_limit_ok():
    now = time.time()
    global diagnosis_timestamps
    diagnosis_timestamps = [t for t in diagnosis_timestamps if now - t < 3600]
    return len(diagnosis_timestamps) < MAX_DIAGNOSES_PER_HOUR

def record_diagnosis_event():
    diagnosis_timestamps.append(time.time())

def infer_severity_hint(logs):
    l = (logs or "").lower()
    if any(x in l for x in ("fatal", "oom", "panic", "killed", "segmentation", "corruption")):
        return "high"
    if any(x in l for x in ("traceback", "exception", "crash")):
        return "medium"
    return "unknown"

def get_container_telemetry_snapshot(container_name):
    try:
        client = get_docker_client()
        if not client:
            return None
        c = client.containers.get(container_name)
        if c.status != "running":
            return None
        s = c.stats(stream=False)
        cpu_delta = s["cpu_stats"]["cpu_usage"]["total_usage"] - s["precpu_stats"]["cpu_usage"]["total_usage"]
        sys_delta = s["cpu_stats"]["system_cpu_usage"] - s["precpu_stats"]["system_cpu_usage"]
        cpu_pct = (cpu_delta / sys_delta) * s["cpu_stats"].get("online_cpus", 1) * 100.0 if sys_delta > 0 else 0.0
        mem_mb = s["memory_stats"].get("usage", 0) / (1024 * 1024)
        net_rx = net_tx = 0.0
        for nw in s.get("networks", {}).values():
            net_rx += nw.get("rx_bytes", 0)
            net_tx += nw.get("tx_bytes", 0)
        return {
            "cpu_percent": round(min(cpu_pct, 100.0), 2),
            "mem_mb": round(mem_mb, 2),
            "net_rx_mb": round(net_rx / (1024 * 1024), 4),
            "net_tx_mb": round(net_tx / (1024 * 1024), 4),
        }
    except Exception:
        return None

def init_db():
    global AI_PROVIDER
    retries = 5
    conn = None
    while retries > 0:
        conn = get_db_connection()
        if conn: break
        logger.info(f"Waiting for Postgres... ({retries} retries left)")
        time.sleep(5)
        retries -= 1
        
    if not conn:
        logger.error("Could not connect to Postgres during init_db.")
        return
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute('''
                    CREATE TABLE IF NOT EXISTS diagnoses (
                        id SERIAL PRIMARY KEY, container TEXT, timestamp TIMESTAMPTZ, root_cause TEXT, severity TEXT, suggested_fix TEXT, auto_restart_safe BOOLEAN, estimated_impact TEXT, config_suggestions JSONB, likely_recurring BOOLEAN,
                        provider_used TEXT, model_used TEXT, latency_ms INTEGER, fallback_used BOOLEAN DEFAULT FALSE, diag_status TEXT DEFAULT 'success', diag_error TEXT,
                        cpu_at_detection DOUBLE PRECISION, mem_at_detection_mb DOUBLE PRECISION, net_rx_at_detection_mb DOUBLE PRECISION, net_tx_at_detection_mb DOUBLE PRECISION
                    )
                ''')
                cur.execute("ALTER TABLE diagnoses ADD COLUMN IF NOT EXISTS provider_used TEXT")
                cur.execute("ALTER TABLE diagnoses ADD COLUMN IF NOT EXISTS model_used TEXT")
                cur.execute("ALTER TABLE diagnoses ADD COLUMN IF NOT EXISTS latency_ms INTEGER")
                cur.execute("ALTER TABLE diagnoses ADD COLUMN IF NOT EXISTS fallback_used BOOLEAN DEFAULT FALSE")
                cur.execute("ALTER TABLE diagnoses ADD COLUMN IF NOT EXISTS diag_status TEXT DEFAULT 'success'")
                cur.execute("ALTER TABLE diagnoses ADD COLUMN IF NOT EXISTS diag_error TEXT")
                cur.execute("ALTER TABLE diagnoses ADD COLUMN IF NOT EXISTS cpu_at_detection DOUBLE PRECISION")
                cur.execute("ALTER TABLE diagnoses ADD COLUMN IF NOT EXISTS mem_at_detection_mb DOUBLE PRECISION")
                cur.execute("ALTER TABLE diagnoses ADD COLUMN IF NOT EXISTS net_rx_at_detection_mb DOUBLE PRECISION")
                cur.execute("ALTER TABLE diagnoses ADD COLUMN IF NOT EXISTS net_tx_at_detection_mb DOUBLE PRECISION")
                cur.execute("ALTER TABLE diagnoses ADD COLUMN IF NOT EXISTS is_dismissed BOOLEAN DEFAULT FALSE")
                cur.execute('CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT)')
                cur.execute('''
                    CREATE TABLE IF NOT EXISTS incident_actions (
                        id SERIAL PRIMARY KEY,
                        incident_id INTEGER REFERENCES diagnoses(id) ON DELETE CASCADE,
                        actor TEXT, action_type TEXT, action_payload JSONB, safety_class TEXT, status TEXT,
                        created_at TIMESTAMPTZ DEFAULT NOW()
                    )
                ''')
                
                # Fetch provider and models if they exist
                cur.execute("SELECT key, value FROM settings WHERE key IN ('ai_provider', 'gemini_model', 'ollama_model')")
                rows = cur.fetchall()
                settings_map = {row[0]: row[1] for row in rows}
                
                if 'ai_provider' in settings_map:
                    AI_PROVIDER = settings_map['ai_provider']
                else:
                    cur.execute('INSERT INTO settings (key, value) VALUES (%s, %s)', ("ai_provider", AI_PROVIDER))
                    
                if 'gemini_model' in settings_map:
                    global GEMINI_MODEL_NAME
                    GEMINI_MODEL_NAME = settings_map['gemini_model']
                else:
                    cur.execute('INSERT INTO settings (key, value) VALUES (%s, %s)', ("gemini_model", GEMINI_MODEL_NAME))
                    
                if 'ollama_model' in settings_map:
                    global OLLAMA_MODEL
                    OLLAMA_MODEL = settings_map['ollama_model']
                else:
                    cur.execute('INSERT INTO settings (key, value) VALUES (%s, %s)', ("ollama_model", OLLAMA_MODEL))
        conn.close()
        logger.info("Database initialized successfully.")
    except Exception as e:
        logger.error(f"Database initialization failed: {e}")

def save_diagnosis(diagnosis_record):
    conn = get_db_connection()
    if not conn:
        logger.warning("Postgres unreachable. Adding record to pending sync.")
        state["pending_sync"].append(diagnosis_record)
        save_state()
        return
    try:
        d = diagnosis_record["diagnosis"]
        with conn:
            with conn.cursor() as cur:
                cur.execute('''
                    INSERT INTO diagnoses (
                        container, timestamp, root_cause, severity, suggested_fix, auto_restart_safe,
                        estimated_impact, config_suggestions, likely_recurring, provider_used,
                        model_used, latency_ms, fallback_used, diag_status, diag_error,
                        cpu_at_detection, mem_at_detection_mb, net_rx_at_detection_mb, net_tx_at_detection_mb
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ''', (
                    diagnosis_record["container"], diagnosis_record["timestamp"], d.get("root_cause"), d.get("severity"),
                    d.get("suggested_fix"), d.get("auto_restart_safe", False), d.get("estimated_impact", ""),
                    json.dumps(d.get("config_suggestions", [])), d.get("likely_recurring", False),
                    diagnosis_record.get("provider_used"), diagnosis_record.get("model_used"), diagnosis_record.get("latency_ms"),
                    diagnosis_record.get("fallback_used", False), diagnosis_record.get("diag_status", "success"),
                    diagnosis_record.get("diag_error"), diagnosis_record.get("cpu_at_detection"),
                    diagnosis_record.get("mem_at_detection_mb"), diagnosis_record.get("net_rx_at_detection_mb"),
                    diagnosis_record.get("net_tx_at_detection_mb")
                ))
        conn.close()
    except Exception as e:
        logger.error(f"Database save failed: {e}. Adding to pending sync.")
        state["pending_sync"].append(diagnosis_record)
        save_state()

def get_history(limit=5000):
    history = []
    conn = get_db_connection()
    if conn:
        try:
            with conn.cursor(cursor_factory=extras.RealDictCursor) as cur:
                cur.execute("SELECT * FROM diagnoses ORDER BY timestamp DESC LIMIT %s", (limit,))
                rows = cur.fetchall()
                for r in rows:
                    history.append({
                        "id": r["id"], 
                        "container": r["container"], 
                        "timestamp": r["timestamp"].isoformat(), 
                        "provider_used": r.get("provider_used"),
                        "model_used": r.get("model_used"),
                        "latency_ms": r.get("latency_ms"),
                        "fallback_used": r.get("fallback_used"),
                        "diag_status": r.get("diag_status", "success"),
                        "diag_error": r.get("diag_error"),
                        "is_dismissed": r.get("is_dismissed", False),
                        "cpu_at_detection": float(r["cpu_at_detection"]) if r.get("cpu_at_detection") is not None else None,
                        "mem_at_detection_mb": float(r["mem_at_detection_mb"]) if r.get("mem_at_detection_mb") is not None else None,
                        "net_rx_at_detection_mb": float(r["net_rx_at_detection_mb"]) if r.get("net_rx_at_detection_mb") is not None else None,
                        "net_tx_at_detection_mb": float(r["net_tx_at_detection_mb"]) if r.get("net_tx_at_detection_mb") is not None else None,
                        "diagnosis": {
                            "root_cause": r["root_cause"], 
                            "severity": r["severity"], 
                            "suggested_fix": r["suggested_fix"], 
                            "auto_restart_safe": r["auto_restart_safe"], 
                            "estimated_impact": r["estimated_impact"], 
                            "config_suggestions": r["config_suggestions"], 
                            "likely_recurring": r["likely_recurring"]
                        }
                    })
            conn.close()
        except Exception as e:
            logger.error(f"Postgres history fetch failed: {e}")
    
    # Fallback/Merge with JSON state
    if os.path.exists(FAILOVER_FILE):
        try:
            with open(FAILOVER_FILE, "r") as f:
                failover_state = json.load(f)
                pending = failover_state.get("pending_sync", [])
                for rec in pending:
                    if not any(h.get("timestamp") == rec.get("timestamp") for h in history):
                        history.append(rec)
        except: pass
    history.sort(key=lambda x: x["timestamp"], reverse=True)
    return history[:limit]

def get_incident_by_id(incident_id):
    conn = get_db_connection()
    if not conn:
        return None
    try:
        with conn.cursor(cursor_factory=extras.RealDictCursor) as cur:
            cur.execute("SELECT * FROM diagnoses WHERE id = %s", (incident_id,))
            r = cur.fetchone()
        conn.close()
        if not r:
            return None
        return {
            "id": r["id"],
            "container": r["container"],
            "timestamp": r["timestamp"].isoformat() if hasattr(r["timestamp"], "isoformat") else str(r["timestamp"]),
            "provider_used": r.get("provider_used"),
            "model_used": r.get("model_used"),
            "latency_ms": r.get("latency_ms"),
            "fallback_used": r.get("fallback_used"),
            "diag_status": r.get("diag_status", "success"),
            "diag_error": r.get("diag_error"),
            "cpu_at_detection": float(r["cpu_at_detection"]) if r.get("cpu_at_detection") is not None else None,
            "mem_at_detection_mb": float(r["mem_at_detection_mb"]) if r.get("mem_at_detection_mb") is not None else None,
            "net_rx_at_detection_mb": float(r["net_rx_at_detection_mb"]) if r.get("net_rx_at_detection_mb") is not None else None,
            "net_tx_at_detection_mb": float(r["net_tx_at_detection_mb"]) if r.get("net_tx_at_detection_mb") is not None else None,
            "diagnosis": {
                "root_cause": r["root_cause"], "severity": r["severity"], "suggested_fix": r["suggested_fix"],
                "auto_restart_safe": r["auto_restart_safe"], "estimated_impact": r["estimated_impact"],
                "config_suggestions": r["config_suggestions"], "likely_recurring": r["likely_recurring"]
            }
        }
    except Exception:
        return None

def log_incident_action(incident_id, actor, action_type, payload, safety_class, status):
    conn = get_db_connection()
    if not conn:
        return
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO incident_actions (incident_id, actor, action_type, action_payload, safety_class, status) VALUES (%s,%s,%s,%s,%s,%s)",
                    (incident_id, actor, action_type, extras.Json(payload or {}), safety_class, status),
                )
        conn.close()
    except Exception:
        pass

def build_incident_bundle(incident_id):
    inc = get_incident_by_id(incident_id)
    if not inc:
        return None
    logs = get_container_logs(inc["container"])
    if len(logs) > 20000:
        logs = "[truncated]\n" + logs[-20000:]
    return {
        "schema_version": 1,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "incident": inc,
        "logs_tail": logs,
        "telemetry_at_detection": {
            "cpu_at_detection": inc.get("cpu_at_detection"),
            "mem_at_detection_mb": inc.get("mem_at_detection_mb"),
            "net_rx_at_detection_mb": inc.get("net_rx_at_detection_mb"),
            "net_tx_at_detection_mb": inc.get("net_tx_at_detection_mb"),
        }
    }

def ai_plaintext_copilot(prompt_text):
    if AI_PROVIDER == "GEMINI" and gemini_client:
        try:
            started = time.perf_counter()
            response = gemini_client.models.generate_content(model=GEMINI_MODEL_NAME, contents=prompt_text)
            latency_ms = int((time.perf_counter() - started) * 1000)
            text = (response.text or "").strip()
            if text:
                return {"text": text, "provider_used": "GEMINI", "model_used": GEMINI_MODEL_NAME, "latency_ms": latency_ms}
        except Exception as e:
            logger.warning(f"Gemini copilot failed: {e}")
            
    if AI_PROVIDER == "OLLAMA" or not gemini_client:
        try:
            started = time.perf_counter()
            res = requests.post(
                f"{OLLAMA_BASE_URL}/api/generate",
                json={"model": OLLAMA_MODEL, "prompt": prompt_text, "stream": False},
                timeout=OLLAMA_TIMEOUT_SECONDS,
            )
            res.raise_for_status()
            latency_ms = int((time.perf_counter() - started) * 1000)
            text = (res.json().get("response") or "").strip()
            if text:
                fb = AI_PROVIDER == "GEMINI"
                return {"text": text, "provider_used": "OLLAMA", "model_used": OLLAMA_MODEL, "latency_ms": latency_ms, "fallback_used": fb}
        except Exception as e:
            logger.warning(f"Ollama copilot failed: {e}")
            
    if AI_PROVIDER == "OLLAMA" and gemini_client:
        try:
            started = time.perf_counter()
            response = gemini_client.models.generate_content(model=GEMINI_MODEL_NAME, contents=prompt_text)
            latency_ms = int((time.perf_counter() - started) * 1000)
            text = (response.text or "").strip()
            if text:
                return {"text": text, "provider_used": "GEMINI", "model_used": GEMINI_MODEL_NAME, "latency_ms": latency_ms, "fallback_used": True}
        except Exception as e:
            logger.error(f"Gemini copilot fallback failed: {e}")
            
    return {"text": "Copilot could not reach any AI provider. Check GEMINI_API_KEY and OLLAMA_BASE_URL.", "provider_used": None, "model_used": None, "latency_ms": None}

def run_incident_copilot(bundle, user_message):
    inc = bundle.get("incident") or {}
    logs = bundle.get("logs_tail") or ""
    if len(logs) > 8000:
        logs = "[truncated]\n" + logs[-8000:]
    ctx = json.dumps(inc, default=str)
    if len(ctx) > 14000:
        ctx = ctx[:14000] + "…"
    prompt = f"""You are a senior SRE helping debug a Docker container incident. Answer only in context of the data below.

Stored incident record (JSON):
{ctx}

Recent log tail (may be partial):
{logs}

Operator question:
{user_message}

Rules:
- Keep the response concise, practical, and command-first.
- Use this exact structure:
  1) Summary (1-2 short lines)
  2) Run these commands (numbered list; command in fenced bash blocks)
  3) Expected results
  4) Safe fix steps
  5) Risky steps (if needed) with [RISKY] prefix
- Do not invent log lines not present above."""
    return ai_plaintext_copilot(prompt)

def get_docker_client():
    global docker_client_cache
    if docker_client_cache: return docker_client_cache
    
    # Try multiple discovery methods
    discovery_strategies = [
        lambda: docker.from_env(), # Standard SDK discovery
        lambda: docker.DockerClient(base_url='unix:///var/run/docker.sock', timeout=5),
        lambda: docker.DockerClient(base_url='unix:///host/var/run/docker.sock', timeout=5),
        lambda: docker.DockerClient(base_url='tcp://host.docker.internal:2375', timeout=5)
    ]
    
    # Verbose Host Audit
    import os as host_os
    uid = host_os.getuid()
    socket_exists = host_os.path.exists('/var/run/docker.sock')
    logger.info(f"🔍 Host Audit: running as UID {uid}. Socket exists: {socket_exists}")
    
    for strategy in discovery_strategies:
        try:
            client = strategy()
            client.ping()
            docker_client_cache = client
            logger.info("✅ Successfully connected to Docker engine")
            return client
        except Exception as e:
            logger.warning(f"⚠️ Docker discovery strategy failed: {e}")
            continue
            
    logger.error("❌ CRITICAL: All Docker connection strategies failed. Monitoring restricted.")
    return None

def get_real_stats():
    global health_history
    client = get_docker_client()
    if not client:
        return {"status": "ok", "system": {"cpu": "0%", "mem": "0 MB", "net_rx": "0 MB", "net_tx": "0 MB", "health_score": "100%", "container_count": 0, "running_count": 0, "health_history": health_history}, "containers": []}
    
    monitored = get_monitored_containers()
    stats_list = []
    total_cpu = 0.0
    total_mem_usage = 0.0
    total_net_rx = 0.0
    total_net_tx = 0.0
    
    for cn in monitored:
        try:
            c = client.containers.get(cn.name if hasattr(cn, "name") else cn)
            if c.status != "running":
                stats_list.append({"name": cn, "cpu": "—", "mem": "—", "status": c.status})
                continue
            
            s = c.stats(stream=False)
            
            # Simplified CPU pct for performance
            cpu_delta = s["cpu_stats"]["cpu_usage"]["total_usage"] - s["precpu_stats"]["cpu_usage"]["total_usage"]
            sys_delta = s["cpu_stats"]["system_cpu_usage"] - s["precpu_stats"]["system_cpu_usage"]
            cpu_pct = (cpu_delta / sys_delta) * s["cpu_stats"].get("online_cpus", 1) * 100.0 if sys_delta > 0 else 0
            
            # MEM
            mem_usage = s["memory_stats"].get("usage", 0) / (1024 * 1024)
            
            # NET
            networks = s.get("networks", {})
            for nw in networks.values():
                total_net_rx += nw.get("rx_bytes", 0)
                total_net_tx += nw.get("tx_bytes", 0)
            
            total_cpu += cpu_pct
            total_mem_usage += mem_usage
            stats_list.append({"name": cn, "cpu": f"{cpu_pct:.1f}%", "mem": f"{mem_usage:.1f}MB", "status": c.status})
        except Exception as e:
            stats_list.append({"name": cn, "cpu": "—", "mem": "—", "status": "unknown"})
            continue
        
    running_count = len([s for s in stats_list if s["status"] == "running"])
    total_count = len(monitored)
    health_score = (running_count / total_count * 100) if total_count > 0 else 100
    
    health_history = health_history[1:] + [health_score]
    
    return {
        "status": "ok",
        "system": {
            "cpu": f"{min(total_cpu, 100):.1f}%",
            "mem": f"{total_mem_usage:.1f} MB",
            "net_rx": f"{total_net_rx / (1024*1024):.2f} MB",
            "net_tx": f"{total_net_tx / (1024*1024):.2f} MB",
            "health_score": f"{int(health_score)}%",
            "container_count": total_count,
            "running_count": running_count,
            "health_history": health_history
        },
        "containers": stats_list
    }

def get_monitored_containers():
    try:
        client = get_docker_client()
        if not client: return []
        all_c = client.containers.list(all=True)
        # Exclude ourselves and those with ignore label
        discovered = []
        for c in all_c:
            if "doctor" in c.name or "db" == c.name: continue
            if c.labels.get("container-doctor.ignore") == "true": continue
            discovered.append(c.name)
            
        if TARGET_CONTAINERS_RAW != "*" and TARGET_CONTAINERS_RAW.strip():
            targets = [c.strip() for c in TARGET_CONTAINERS_RAW.split(",") if c.strip()]
            return [n for n in discovered if n in targets]
        return discovered
    except Exception as e:
        logger.error(f"Discovery failed: {e}")
        return []

def detect_errors(logs):
    patterns = ["error", "exception", "traceback", "failed", "crash", "fatal", "panic", "oom", "connection refused", "timeout"]
    logs_lower = logs.lower()
    return [p for p in patterns if p in logs_lower]

def get_container_logs(container_name):
    try:
        client = get_docker_client()
        if not client: return ""
        container = client.containers.get(container_name)
        return container.logs(tail=LOG_LINES).decode('utf-8')
    except Exception as e:
        logger.debug(f"Log fetch failed for {container_name}: {e}")
        return ""

def is_new_error(container_name, logs, errors):
    log_hash = hash(logs[-250:]) # Hash last 250 chars of logs
    last_hash = last_error_hashes.get(container_name)
    if log_hash != last_hash:
        last_error_hashes[container_name] = log_hash
        save_state()
        return True
    return False

def get_diagnosis(container_name, logs, errors, telemetry_snapshot=None):
    global FALLBACK_MODE
    effective_provider = AI_PROVIDER
    if AI_ROUTING_MODE == "SEVERITY_AWARE" and infer_severity_hint(logs) == "high" and gemini_client:
        effective_provider = "GEMINI"

    telemetry_block = ""
    if telemetry_snapshot:
        telemetry_block = f"""
    Resource snapshot at detection:
    - CPU: {telemetry_snapshot.get('cpu_percent')}%
    - RAM: {telemetry_snapshot.get('mem_mb')} MB
    - Net RX: {telemetry_snapshot.get('net_rx_mb')} MB, Net TX: {telemetry_snapshot.get('net_tx_mb')} MB
    """

    prompt = f"""
    You are a DevOps expert. Analyze these logs from container '{container_name}':
    {logs}
    Detected potential errors: {errors}
    {telemetry_block}
    Return a JSON object ONLY with fields: root_cause, severity, suggested_fix, auto_restart_safe, estimated_impact, config_suggestions, likely_recurring.
    """

    def run_gemini():
        if not gemini_client:
            return None, "Gemini client unavailable", None
        last_error = None
        for attempt in range(1, AI_RETRY_COUNT + 1):
            try:
                started = time.perf_counter()
                response = gemini_client.models.generate_content(model=GEMINI_MODEL_NAME, contents=prompt)
                return response.text, None, int((time.perf_counter() - started) * 1000)
            except Exception as e:
                last_error = str(e)
                if attempt < AI_RETRY_COUNT:
                    time.sleep(AI_RETRY_BACKOFF_SECONDS * attempt)
        return None, last_error, None

    def run_ollama():
        last_error = None
        for attempt in range(1, AI_RETRY_COUNT + 1):
            try:
                started = time.perf_counter()
                res = requests.post(
                    f"{OLLAMA_BASE_URL}/api/generate",
                    json={"model": OLLAMA_MODEL, "prompt": prompt, "stream": False, "format": "json"},
                    timeout=OLLAMA_TIMEOUT_SECONDS,
                )
                res.raise_for_status()
                return res.json().get("response", "{}"), None, int((time.perf_counter() - started) * 1000)
            except Exception as e:
                last_error = str(e)
                if attempt < AI_RETRY_COUNT:
                    time.sleep(AI_RETRY_BACKOFF_SECONDS * attempt)
        return None, last_error, None

    if effective_provider == "GEMINI":
        text, err, latency_ms = run_gemini()
        if text:
            FALLBACK_MODE = False
            return {"text": text, "provider_used": "GEMINI", "model_used": GEMINI_MODEL_NAME, "latency_ms": latency_ms, "fallback_used": False, "diag_status": "success", "diag_error": None}
        FALLBACK_MODE = True
        text, err, latency_ms = run_ollama()
        if text:
            return {"text": text, "provider_used": "OLLAMA", "model_used": OLLAMA_MODEL, "latency_ms": latency_ms, "fallback_used": True, "diag_status": "success", "diag_error": None}
        return {"text": "{}", "provider_used": "OLLAMA", "model_used": OLLAMA_MODEL, "latency_ms": None, "fallback_used": True, "diag_status": "failed", "diag_error": err}

    text, err, latency_ms = run_ollama()
    if text:
        FALLBACK_MODE = False
        return {"text": text, "provider_used": "OLLAMA", "model_used": OLLAMA_MODEL, "latency_ms": latency_ms, "fallback_used": False, "diag_status": "success", "diag_error": None}
    FALLBACK_MODE = True
    text, gem_err, latency_ms = run_gemini()
    if text:
        return {"text": text, "provider_used": "GEMINI", "model_used": GEMINI_MODEL_NAME, "latency_ms": latency_ms, "fallback_used": True, "diag_status": "success", "diag_error": None}
    return {"text": "{}", "provider_used": "GEMINI", "model_used": GEMINI_MODEL_NAME, "latency_ms": None, "fallback_used": True, "diag_status": "failed", "diag_error": gem_err}

def parse_diagnosis(text):
    try:
        # Extract JSON if wrapped in code blocks
        match = re.search(r'\{.*\}', text, re.DOTALL)
        if match: text = match.group()
        return json.loads(text)
    except: return None

def send_slack_alert(container_name, diagnosis):
    if not SLACK_WEBHOOK:
        logger.info(f"🔇 Slack Webhook not configured. Skipping alert for {container_name}")
        return
    
    logger.info(f"🔔 Formatting and sending Slack alert for {container_name}")
    severity_emoji = "🚨" if diagnosis.get("severity") == "high" else "⚠️"
    blocks = [
        {
            "type": "header",
            "text": {"type": "plain_text", "text": f"{severity_emoji} Container Issue: {container_name}"}
        },
        {
            "type": "section",
            "text": {
                "type": "mrkdwn",
                "text": f"*Root Cause:* {diagnosis.get('root_cause')}\n*Severity:* {diagnosis.get('severity')}\n*Suggested Fix:* {diagnosis.get('suggested_fix')}"
            }
        },
        {
            "type": "actions",
            "elements": [
                {
                    "type": "button",
                    "text": {"type": "plain_text", "text": "🚀 Approve Fix"},
                    "style": "primary",
                    "action_id": "approve_fix",
                    "value": json.dumps({"container": container_name, "action": "restart"})
                },
                {
                    "type": "button",
                    "text": {"type": "plain_text", "text": "❌ Ignore"},
                    "action_id": "ignore_fix",
                    "value": json.dumps({"container": container_name, "action": "ignore"})
                }
            ]
        }
    ]
    
    try:
        response = requests.post(SLACK_WEBHOOK, json={"blocks": blocks}, timeout=5)
        if response.status_code == 200:
            logger.info("✅ Slack alert dispatched successfully")
        else:
            logger.error(f"❌ Slack alert failed with status code: {response.status_code}")
    except Exception as e:
        logger.error(f"❌ Failed to reach Slack API: {e}")

@app.route("/slack/interact", methods=["POST"])
def slack_interact():
    payload = json.loads(request.form.get("payload"))
    user = payload.get("user", {}).get("name", "Unknown")
    action = payload["actions"][0]
    action_id = action["action_id"]
    data = json.loads(action["value"])
    
    container = data["container"]
    
    if action_id == "approve_fix":
        logger.info(f"User {user} approved fix for {container}")
        success = perform_restart(container)
        status_text = "✅ Fix Applied" if success else "❌ Fix Failed"
    else:
        logger.info(f"User {user} ignored fix for {container}")
        status_text = "🔘 Ignored by user"

    # Update the original message
    return jsonify({
        "replace_original": True,
        "text": f"*{status_text}* for `{container}` (Action by @{user})"
    })

def perform_restart(container_name):
    if not apply_fix_policy(container_name, "RESTART"):
        logger.warning(f"Policy blocked RESTART for {container_name}")
        return False
    try: client = get_docker_client(); container = client.containers.get(container_name); container.restart(timeout=30); return True
    except Exception as e:
        logger.error(f"Restart failed for {container_name}: {e}")
        return False

def apply_fix_policy(container_name, action):
    policy = DOCTOR_POLICIES.get(container_name, "AUTO_RESTART")
    if policy == "NEVER_RESTART" and action == "RESTART":
        return False
    return True

@app.route("/")
def dashboard():
    init_stats = get_real_stats()
    s = init_stats.get("system", {})
    init_cpu = s.get("cpu", "0%")
    init_mem = s.get("mem", "0 MB")
    init_net_rx = s.get("net_rx", "0.00 MB")
    init_net_tx = s.get("net_tx", "0.00 MB")
    init_total = s.get("container_count", "--")
    init_health = s.get("health_score", "--%")
    init_running = s.get("running_count", "--")
    
    gemini_color = "text-white" if AI_PROVIDER == "GEMINI" else "text-slate-500"
    ollama_color = "text-white" if AI_PROVIDER == "OLLAMA" else "text-slate-500"
    toggle_pos = "left-[50%]" if AI_PROVIDER == "OLLAMA" else "left-[2px]"
    
    raw_html = """
    <!DOCTYPE html>
    <html lang="en">
    <head>
        <meta charset="UTF-8">
        <title>Container Doctor PRO</title>
        <script src="https://cdn.tailwindcss.com"></script>
        <link href="https://fonts.googleapis.com/css2?family=Outfit:wght@300;400;600;800&display=swap" rel="stylesheet">
        <style>
            :root { --bg: #0b1120; --sidebar: #0f172a; --accent: #38bdf8; --glass: rgba(30, 41, 59, 0.7); }
            body { font-family: 'Outfit', sans-serif; background: var(--bg); color: #f8fafc; margin: 0; display: flex; height: 100vh; overflow: hidden; }
            .glass { background: var(--glass); backdrop-filter: blur(20px); border: 1px solid rgba(255,255,255,0.08); box-shadow: 0 8px 32px 0 rgba(0,0,0,0.37); }
            aside { width: 300px; background: #0b1120; border-right: 1px solid rgba(255,255,255,0.05); padding: 2rem; display: flex; flex-direction: column; }
            main { flex: 1; padding: 2.5rem; overflow-y: auto; background: radial-gradient(circle at top right, #1e293b, #0b1120); }
            .toggle-btn { position: relative; width: 260px; height: 50px; background: rgba(30, 41, 59, 0.8); border-radius: 25px; padding: 4px; display: flex; align-items: center; border: 1px solid rgba(255,255,255,0.1); cursor: pointer; }
            .toggle-slider { position: absolute; width: 126px; height: 42px; background: linear-gradient(to right, #0ea5e9, #38bdf8); border-radius: 21px; transition: all 0.4s cubic-bezier(0.4, 0, 0.2, 1); box-shadow: 0 0 15px rgba(14, 165, 233, 0.5); }
            .toggle-label { position: relative; width: 50%; text-align: center; font-size: 13px; font-weight: 700; z-index: 10; display: flex; align-items: center; justify-content: center; gap: 8px; }
            .card-glow-blue { border-color: rgba(14, 165, 233, 0.3); }
            .card-glow-emerald { border-color: rgba(16, 185, 129, 0.3); }
            .card-glow-orange { border-color: rgba(249, 115, 22, 0.3); }
            .status-tag { font-size: 10px; font-weight: 800; padding: 2px 8px; border-radius: 4px; text-transform: uppercase; }
        </style>
    </head>
    <body class="antialiased">
        <aside>
            <div class="flex items-center gap-3 mb-10">
                <div class="w-10 h-10 bg-sky-500 rounded-xl flex items-center justify-center text-2xl">🩺</div>
                <h2 class="text-xl font-extrabold tracking-tight text-white">CONTAINER<br><span class="text-sky-400">DOCTOR PRO</span></h2>
            </div>
            
            <nav class="space-y-2 flex-grow">
                <div class="flex items-center gap-3 px-4 py-3 rounded-xl bg-sky-500/10 text-sky-400 font-bold cursor-pointer"><span>📊</span> Dashboard</div>
                <div onclick="openContainersModal()" class="flex items-center gap-3 px-4 py-3 rounded-xl text-slate-400 cursor-pointer hover:bg-white/5"><span>📦</span> Containers</div>
                <div onclick="openHistoryModal()" class="flex items-center gap-3 px-4 py-3 rounded-xl text-slate-400 cursor-pointer hover:bg-white/5"><span>🕒</span> History</div>
                <div onclick="openSettingsModal()" class="flex items-center gap-3 px-4 py-3 rounded-xl text-slate-400 cursor-pointer hover:bg-white/5"><span>⚙️</span> Settings</div>
            </nav>

            <div class="mt-auto space-y-6 pt-10 border-t border-white/5">
                <div>
                    <div class="flex justify-between text-[11px] font-bold text-slate-500 mb-2 uppercase"><span>CPU</span> <span id="side-cpu" class="text-white">__INIT_CPU__</span></div>
                    <div class="h-1.5 w-full bg-slate-800 rounded-full overflow-hidden"><div id="side-cpu-fill" class="h-full bg-sky-500 transition-all duration-500 shadow-[0_0_8px_#0ea5e9]" style="width: __INIT_CPU__"></div></div>
                </div>
                <div>
                    <div class="flex justify-between text-[11px] font-bold text-slate-500 mb-2 uppercase"><span>RAM</span> <span id="side-mem" class="text-white">__INIT_MEM__</span></div>
                    <div class="h-1.5 w-full bg-slate-800 rounded-full overflow-hidden"><div id="side-ram-fill" class="h-full bg-indigo-500 transition-all duration-500" style="width: 45%"></div></div>
                </div>
                <div>
                    <div class="flex justify-between text-[11px] font-bold text-slate-500 mb-2 uppercase"><span>Network usage</span> <span id="side-net" class="text-white">__INIT_NET_RX__</span></div>
                    <div class="text-[10px] text-slate-500 mt-1"><span id="net-rx">__INIT_NET_RX__</span> usage | <span id="net-tx">__INIT_NET_TX__</span> MB/s</div>
                </div>
                <div>
                    <h5 class="text-[11px] font-bold text-slate-500 mb-4 uppercase">Container Health History</h5>
                    <div class="h-24 w-full relative">
                        <svg id="health-chart" viewBox="0 0 100 40" class="w-full h-full preserve-3d">
                            <path id="health-path" d="" fill="none" stroke="#2dd4bf" stroke-width="2" vector-effect="non-scaling-stroke" />
                            <path id="health-area" d="" fill="url(#grad)" opacity="0.2" />
                            <defs><linearGradient id="grad" x1="0%" y1="0%" x2="0%" y2="100%"><stop offset="0%" style="stop-color:#2dd4bf;stop-opacity:1" /><stop offset="100%" style="stop-color:#2dd4bf;stop-opacity:0" /></linearGradient></defs>
                        </svg>
                    </div>
                </div>
            </div>
        </aside>

        <main>
            <div class="flex justify-between items-center mb-10">
                <div class="flex items-center gap-10">
                    <div class="text-[10px] uppercase font-bold tracking-widest __DOCKER_COLOR__">Docker: __DOCKER_STATUS__</div>
                    <div class="text-[10px] uppercase font-bold tracking-widest __DB_COLOR__">Storage: __DB_STATUS__</div>
                    <div onclick="window.location.href='/api/export'" class="ml-4 text-[11px] font-black text-sky-400 cursor-pointer bg-sky-500/10 px-4 py-2 rounded-xl hover:bg-sky-500/20 transition-all flex items-center gap-2 border border-sky-500/20">💾 EXPORT REPORT</div>
                </div>
                <div class="toggle-btn" onclick="setProvider()">
                    <div class="toggle-slider __TOGGLE_POS__"></div>
                    <div class="toggle-label __GEMINI_COLOR__">✨ Gemini Cloud</div>
                    <div class="toggle-label __OLLAMA_COLOR__">🦙 Local Ollama</div>
                </div>
            </div>

            <div class="grid grid-cols-4 gap-6 mb-12">
                <div class="glass p-6 rounded-2xl card-glow-blue border-sky-500/20"><h5 class="text-slate-500 text-[11px] font-bold uppercase mb-4">Total Containers</h5><div class="flex items-baseline gap-2"><span id="stat-total" class="text-4xl font-extrabold text-white">__INIT_TOTAL__</span><span class="text-emerald-400 text-xs font-bold">Active</span></div></div>
                <div class="glass p-6 rounded-2xl card-glow-emerald border-emerald-500/20"><h5 class="text-slate-500 text-[11px] font-bold uppercase mb-4">Health Score</h5><div class="flex items-baseline gap-2"><span id="stat-health" class="text-4xl font-extrabold text-emerald-400">__INIT_HEALTH__</span><span class="text-emerald-400 text-xs font-bold">Stable</span></div></div>
                <div class="glass p-6 rounded-2xl card-glow-blue border-sky-500/20"><h5 class="text-slate-500 text-[11px] font-bold uppercase mb-4">Active Nodes</h5><div class="flex items-baseline gap-2"><span id="stat-running" class="text-4xl font-extrabold text-sky-400">__INIT_RUNNING__</span><span class="text-sky-400 text-xs font-bold">Running</span></div></div>
                <div class="glass p-6 rounded-2xl card-glow-orange border-orange-500/20"><h5 class="text-slate-500 text-[11px] font-bold uppercase mb-4">Recent Alerts</h5><div class="flex items-baseline gap-2"><span id="stat-alerts" class="text-4xl font-extrabold text-orange-500">0</span><span class="text-orange-500 text-xs font-bold uppercase">Critical</span></div></div>
            </div>

            <div class="grid grid-cols-3 gap-4 mb-6">
                <div class="glass p-4 rounded-2xl">
                    <div class="text-[10px] text-slate-500 uppercase font-bold">AI requests/hour</div>
                    <div id="ai-req-hour" class="text-2xl font-extrabold text-sky-400">0</div>
                </div>
                <div class="glass p-4 rounded-2xl">
                    <div class="text-[10px] text-slate-500 uppercase font-bold">AI avg latency</div>
                    <div id="ai-latency" class="text-2xl font-extrabold text-emerald-400">-- ms</div>
                </div>
                <div class="glass p-4 rounded-2xl">
                    <div class="text-[10px] text-slate-500 uppercase font-bold">Fallback rate</div>
                    <div id="ai-fallback-rate" class="text-2xl font-extrabold text-orange-400">0%</div>
                </div>
            </div>
            <div class="mb-6"><h3 class="text-xl font-bold text-white mb-1">AI-Powered Diagnoses & Remediation</h3><p class="text-slate-500 text-sm">Active Model: <span class="__MODEL_COLOR__">__GEMINI_MODEL__</span>__FALLBACK_MSG__</p></div>

            <div id="history-container" class="space-y-6">
                <!-- Diagnoses injected here -->
            </div>
        </main>

        <div id="history-modal" style="display:none" class="fixed inset-0 bg-slate-950/80 backdrop-blur-xl items-center justify-center p-8 z-50">
            <div class="glass w-full max-w-5xl rounded-3xl flex flex-col h-[85vh] overflow-hidden border-white/10 shadow-2xl">
                <div class="p-8 border-b border-white/5 flex flex-col gap-4">
                    <div class="flex justify-between items-center">
                        <h3 class="text-xl font-bold">🕒 Incident History Archive</h3>
                        <button onclick="document.getElementById('history-modal').style.display='none'" class="text-2xl text-slate-400 hover:text-white">&times;</button>
                    </div>
                    <input id="hist-search" onkeyup="filterHistory()" type="text" placeholder="Search by Container or Incident ID..." class="w-full bg-slate-900/60 border border-white/10 text-white p-3 rounded-xl text-sm focus:outline-none focus:border-sky-500/50">
                </div>
                <div id="modal-content" class="p-8 overflow-y-auto space-y-4"></div>
            </div>
        </div>
        <div id="containers-modal" style="display:none" class="fixed inset-0 bg-slate-950/80 backdrop-blur-xl items-center justify-center p-8 z-50">
            <div class="glass w-full max-w-3xl rounded-3xl p-6 border-white/10 h-[80vh] flex flex-col">
                <div class="flex justify-between items-center mb-6">
                    <h3 class="text-xl font-bold">📦 Monitored Containers</h3>
                    <button onclick="closeModal('containers-modal')" class="text-2xl text-slate-400 hover:text-white">&times;</button>
                </div>
                <div class="flex gap-4 mb-4">
                    <input id="cont-search" onkeyup="filterContainers()" type="text" placeholder="Search container name..." class="flex-1 bg-slate-900 border border-white/10 rounded-lg p-2 text-white text-sm focus:outline-none">
                    <select id="cont-status" onchange="filterContainers()" class="w-40 bg-slate-900 border border-white/10 rounded-lg p-2 text-white text-sm focus:outline-none">
                        <option value="ALL">All Status</option>
                        <option value="running">Running</option>
                        <option value="exited">Exited/Inactive</option>
                    </select>
                </div>
                <div id="containers-content" class="space-y-3 overflow-y-auto pr-2 flex-1"></div>
            </div>
        </div>
        <div id="settings-modal" style="display:none" class="fixed inset-0 bg-slate-950/80 backdrop-blur-xl items-center justify-center p-8 z-50">
            <div class="glass w-full max-w-lg rounded-3xl p-6 border-white/10">
                <div class="flex justify-between items-center mb-4"><h3 class="text-xl font-bold">⚙️ Runtime Settings</h3><button onclick="closeModal('settings-modal')" class="text-2xl text-slate-400 hover:text-white">&times;</button></div>
                <div class="space-y-4">
                    <div>
                        <label class="block text-xs font-bold text-slate-500 mb-1 uppercase tracking-wider">Gemini Model</label>
                        <select id="set-gemini" class="w-full bg-slate-900 border border-white/10 rounded-lg p-3 text-white text-sm focus:outline-none focus:border-sky-500/50">
                            <option value="__RAW_GEMINI_MODEL__">__RAW_GEMINI_MODEL__ (Current)</option>
                            <option value="gemini-2.5-flash">gemini-2.5-flash</option>
                            <option value="gemini-2.5-pro">gemini-2.5-pro</option>
                            <option value="gemini-2.0-flash">gemini-2.0-flash</option>
                            <option value="gemini-1.5-pro-latest">gemini-1.5-pro-latest</option>
                        </select>
                    </div>
                    <div>
                        <label class="block text-xs font-bold text-slate-500 mb-1 uppercase tracking-wider">Ollama Model</label>
                        <select id="set-ollama" class="w-full bg-slate-900 border border-white/10 rounded-lg p-3 text-white text-sm focus:outline-none focus:border-sky-500/50">
                            <option value="__RAW_OLLAMA_MODEL__">__RAW_OLLAMA_MODEL__ (Current)</option>
                            <option value="llama3.2">llama3.2</option>
                            <option value="llama3">llama3</option>
                            <option value="mistral">mistral</option>
                            <option value="gemma2">gemma2</option>
                            <option value="qwen2.5">qwen2.5</option>
                        </select>
                    </div>
                    <button onclick="saveSettingsForm(this)" class="w-full py-3 rounded-lg bg-emerald-600 hover:bg-emerald-500 text-sm font-black transition-all mb-4">SAVE MODELS</button>
                    <hr class="border-white/10">
                    <p id="prov-state" class="text-[10px] text-slate-400 mb-2 uppercase tracking-wider font-bold">Current Provider: <span class="text-sky-400">__AI_PROVIDER__</span></p>
                    <button onclick="setProvider(this)" class="w-full py-3 rounded-lg bg-slate-800 hover:bg-slate-700 border border-white/5 text-sm font-black transition-all">TOGGLE ACTIVE PROVIDER</button>
                </div>
            </div>
        </div>
        <div id="bundle-modal" style="display:none" class="fixed inset-0 bg-slate-950/80 backdrop-blur-xl items-center justify-center p-8 z-50">
            <div class="glass w-full max-w-5xl rounded-3xl p-6 border-white/10 h-[80vh] flex flex-col">
                <div class="flex justify-between items-center mb-4"><h3 class="text-xl font-bold">📦 Incident Bundle</h3><button onclick="closeModal('bundle-modal')" class="text-2xl text-slate-400 hover:text-white">&times;</button></div>
                <pre id="bundle-content" class="flex-1 overflow-auto text-xs text-slate-300 bg-slate-900/50 rounded-xl p-4"></pre>
            </div>
        </div>
        <div id="copilot-modal" style="display:none" class="fixed inset-0 bg-slate-950/80 backdrop-blur-xl items-center justify-center p-8 z-50">
            <div class="glass w-full max-w-5xl rounded-3xl p-6 border-white/10 h-[80vh] flex flex-col">
                <div class="flex justify-between items-center mb-4"><h3 class="text-xl font-bold">🤖 Incident Copilot</h3><button onclick="closeModal('copilot-modal')" class="text-2xl text-slate-400 hover:text-white">&times;</button></div>
                <textarea id="copilot-q" class="w-full bg-slate-900/60 border border-white/10 rounded-xl p-3 text-sm mb-3" rows="3" placeholder="Ask: why this failed, how to verify, rollback steps..."></textarea>
                <div class="flex gap-2 mb-3"><button id="copilot-ask-btn" onclick="askCopilot()" class="px-4 py-2 rounded-lg bg-sky-500 hover:bg-sky-400 text-xs font-black">Ask Copilot</button><button onclick="copyCopilotReply()" class="px-4 py-2 rounded-lg bg-slate-700 hover:bg-slate-600 text-xs font-bold">Copy Reply</button></div>
                <pre id="copilot-a" class="flex-1 overflow-auto text-xs text-slate-300 bg-slate-900/50 rounded-xl p-4"></pre>
            </div>
        </div>
        <div id="logs-modal" style="display:none" class="fixed inset-0 bg-slate-950/80 backdrop-blur-xl items-center justify-center p-8 z-50">
            <div class="glass w-full max-w-5xl rounded-3xl p-6 border-white/10 h-[80vh] flex flex-col">
                <div class="flex justify-between items-center mb-4"><h3 class="text-xl font-bold">📜 Live Logs</h3><button onclick="closeModal('logs-modal');stopLogsPoll()" class="text-2xl text-slate-400 hover:text-white">&times;</button></div>
                <pre id="logs-content" class="flex-1 overflow-auto text-xs text-slate-300 bg-slate-900/50 rounded-xl p-4"></pre>
            </div>
        </div>

        <script>
            async function loadStats() {
                try {
                    const res = await fetch('/api/stats');
                    const data = await res.json();
                    if (data.status === 'ok') {
                        const s = data.system;
                        document.getElementById('stat-total').innerText = s.container_count;
                        document.getElementById('stat-health').innerText = s.health_score;
                        document.getElementById('stat-running').innerText = s.running_count;
                        document.getElementById('side-cpu').innerText = s.cpu;
                        document.getElementById('side-cpu-fill').style.width = s.cpu;
                        document.getElementById('side-mem').innerText = s.mem;
                        document.getElementById('side-ram-fill').style.width = "45%";
                        document.getElementById('side-net').innerText = s.net_rx;
                        document.getElementById('net-rx').innerText = s.net_rx;
                        document.getElementById('net-tx').innerText = s.net_tx;
                        
                        // Update Health Chart
                        if (s.health_history) {
                            const points = s.health_history.map((h, i) => `${i * (100/(s.health_history.length-1))},${40 - (h*0.4)}`);
                            const d = `M ${points.join(' L ')}`;
                            document.getElementById('health-path').setAttribute('d', d);
                            document.getElementById('health-area').setAttribute('d', `${d} L 100,40 L 0,40 Z`);
                        }
                    }
                } catch(e) {}
            }
            let activeIncidentId = null;
            let activeLogsContainer = null;
            let logsTimer = null;
            async function loadHistory() {
                try {
                    const res = await fetch('/history');
                    const data = await res.json();
                    const safeRows = Array.isArray(data) ? data.filter(i => i && i.diagnosis && i.container) : [];
                    window.allIncidents = safeRows; // For history modal
                    const activeRows = safeRows.filter(i => !i.is_dismissed);
                    document.getElementById('stat-alerts').innerText = activeRows.filter(i => i.diagnosis.severity === 'high').length;
                    const container = document.getElementById('history-container');
                    
                    const dashboardRows = activeRows.slice(0, 3); // Limit to top 3 current
                    
                    if (dashboardRows.length === 0) { container.innerHTML = '<div class="glass p-12 rounded-2xl text-center italic text-slate-500">🛡️ System stable. No active incidents detected.</div>'; }
                    else { container.innerHTML = dashboardRows.map(i => renderCard(i)).join(''); }
                    if (document.getElementById('history-modal').style.display === 'flex') filterHistory();
                } catch(e) {}
            }
            function renderCard(i, isHistory = false) {
                        const isHigh = i.diagnosis.severity === 'high';
                        const hasId = i.id != null && i.id !== '';
                        const prov = i.provider_used || '—';
                        const provBadge = !i.provider_used
                            ? '<span class="px-2 py-0.5 rounded-md bg-slate-800 text-[10px] font-bold text-slate-400 border border-slate-600">Legacy</span>'
                            : (i.provider_used === 'GEMINI'
                                ? '<span class="px-2 py-0.5 rounded-md bg-sky-500/15 text-[10px] font-bold text-sky-300 border border-sky-500/25">GEMINI</span>'
                                : '<span class="px-2 py-0.5 rounded-md bg-violet-500/15 text-[10px] font-bold text-violet-300 border border-violet-500/25">OLLAMA</span>');
                        const lat = (i.latency_ms != null && i.latency_ms !== undefined) ? (i.latency_ms + 'ms') : '—';
                        const fb = i.fallback_used ? ' · fallback' : '';
                        const st = i.diag_status && i.diag_status !== 'success' ? (' · ' + i.diag_status) : '';
                        const telem = (i.cpu_at_detection != null)
                            ? ('CPU ' + i.cpu_at_detection + '% · RAM ' + (i.mem_at_detection_mb != null ? i.mem_at_detection_mb + 'MB' : '—') +
                               ' · Rx ' + (i.net_rx_at_detection_mb != null ? i.net_rx_at_detection_mb + 'MB' : '—') +
                               ' · Tx ' + (i.net_tx_at_detection_mb != null ? i.net_tx_at_detection_mb + 'MB' : '—'))
                            : '';
                        const configs = i.diagnosis.config_suggestions && i.diagnosis.config_suggestions.length > 0 
                            ? `<div class="mt-4 p-3 bg-slate-900/50 rounded-lg border border-white/5">
                                 <div class="text-[10px] font-bold text-sky-400 uppercase mb-2">💡 Config Suggestions</div>
                                 <ul class="text-xs text-slate-400 list-disc ml-4 space-y-1">
                                    ${i.diagnosis.config_suggestions.map(s => `<li>${s}</li>`).join('')}
                                 </ul>
                               </div>` 
                            : '';
                        
                        return `
                        <div class="glass p-8 rounded-2xl relative overflow-hidden border-l-4 ${isHigh ? 'border-orange-500 shadow-[0_0_20px_rgba(249,115,22,0.1)]' : 'border-sky-500'}">
                            <div class="flex justify-between items-start mb-6">
                                <div>
                                    <div class="flex flex-wrap items-center gap-2 mb-2">
                                        ${provBadge}
                                        <span class="text-slate-500 text-[10px] font-mono border border-white/10 px-2 py-0.5 rounded">${hasId ? 'Incident #' + i.id : 'Pending sync'}</span>
                                        <span class="text-slate-300 font-bold">Container: ${i.container}</span>
                                        <span class="text-slate-500 text-xs">ID: ${i.container.substring(0,6)}</span>
                                        <span class="text-slate-300 font-bold">Status: <span class="${isHigh ? 'text-orange-500' : 'text-sky-400'} uppercase">${isHigh ? 'CRITICAL - ' + i.diagnosis.root_cause.split(':')[0] : 'Normal'}</span></span>
                                    </div>
                                    <div class="text-slate-500 text-[10px] uppercase font-bold tracking-widest">${new Date(i.timestamp).toLocaleString()}</div>
                                    <div class="text-[10px] text-slate-300 mt-1">AI: ${prov} · ${i.model_used || ''} · ${lat}${fb}${st}</div>
                                    ${telem ? `<div class="mt-4 mb-4 p-4 rounded-xl bg-gradient-to-br from-slate-800/80 to-slate-900/80 border border-slate-700/50 shadow-lg"><div class="flex items-center gap-2 mb-3"><span class="flex h-6 w-6 items-center justify-center rounded-full bg-emerald-500/20 text-emerald-400 text-xs">📊</span><span class="text-[11px] font-black text-emerald-400 uppercase tracking-widest">Telemetry @ Detection</span></div><div class="grid grid-cols-2 md:grid-cols-4 gap-3"><div class="bg-black/40 p-3 rounded-lg border border-white/5"><div class="text-[10px] text-slate-500 font-bold uppercase mb-1">CPU %</div><div class="text-base font-bold text-white">${i.cpu_at_detection}%</div></div><div class="bg-black/40 p-3 rounded-lg border border-white/5"><div class="text-[10px] text-slate-500 font-bold uppercase mb-1">RAM</div><div class="text-base font-bold text-white">${i.mem_at_detection_mb != null ? i.mem_at_detection_mb + ' MB' : '—'}</div></div><div class="bg-black/40 p-3 rounded-lg border border-white/5"><div class="text-[10px] text-slate-500 font-bold uppercase mb-1">Net Rx</div><div class="text-base font-bold text-white">${i.net_rx_at_detection_mb != null ? i.net_rx_at_detection_mb + ' MB' : '—'}</div></div><div class="bg-black/40 p-3 rounded-lg border border-white/5"><div class="text-[10px] text-slate-500 font-bold uppercase mb-1">Net Tx</div><div class="text-base font-bold text-white">${i.net_tx_at_detection_mb != null ? i.net_tx_at_detection_mb + ' MB' : '—'}</div></div></div></div>` : ''}
                                </div>
                                ${isHigh ? '<span class="text-orange-500 text-2xl animate-pulse">⚠️</span>' : ''}
                            </div>
                            
                            <div class="grid grid-cols-2 gap-6 mb-8">
                                <div class="text-sm"><span class="text-slate-400 font-bold uppercase text-[10px] tracking-wider">Diagnosis</span><br><p class="text-slate-300 mt-1">${i.diagnosis.root_cause}</p></div>
                                <div class="text-sm"><span class="text-slate-400 font-bold uppercase text-[10px] tracking-wider">Suggested Fix</span><br><p class="text-slate-300 mt-1">${i.diagnosis.suggested_fix}</p></div>
                                <div class="text-sm col-span-2"><span class="text-slate-300 font-bold uppercase text-[10px] tracking-wider">Impact</span><br><p class="text-slate-200 mt-1">${i.diagnosis.estimated_impact || 'No immediate impact details.'}</p></div>
                            </div>
                            
                            ${configs}
                            
                            <div class="flex gap-3 mt-8 flex-wrap">
                                <button id="repair-btn-${i.id}" onclick="repair('${i.container}', ${i.id})" class="flex items-center gap-2 px-4 py-2 bg-sky-500 hover:bg-sky-400 text-white rounded-lg text-xs font-black transition-all shadow-lg shadow-sky-500/20">🔧 RESTART</button>
                                <button onclick="showBundle(${i.id})" class="px-4 py-2 bg-indigo-600 hover:bg-indigo-500 text-white rounded-lg text-xs font-bold transition-all">📦 BUNDLE</button>
                                <button onclick="openCopilot(${i.id})" class="px-4 py-2 bg-emerald-600 hover:bg-emerald-500 text-white rounded-lg text-xs font-bold transition-all">🤖 COPILOT</button>
                                <button onclick="openLogs('${i.container}')" class="px-4 py-2 bg-amber-600 hover:bg-amber-500 text-white rounded-lg text-xs font-bold transition-all">📜 LOGS</button>
                                ${!i.is_dismissed ? `<button onclick="dismiss(${i.id})" class="px-4 py-2 bg-slate-800 hover:bg-slate-700 text-slate-300 rounded-lg text-xs font-bold transition-all ml-auto border border-white/5">✕ DISMISS</button>` : `<span class="px-4 py-2 text-slate-500 rounded-lg text-xs font-bold ml-auto italic border border-white/5 opacity-50">Archived</span>`}
                            </div>
                        </div>
                        `;
            }
            async function loadAiMetrics() {
                try {
                    const res = await fetch('/api/ai/metrics');
                    const m = await res.json();
                    const total = (m.meta && m.meta.total_diagnoses) || 0;
                    const avg = (m.latency && m.latency.avg_ms != null) ? Math.round(m.latency.avg_ms) : 0;
                    const legacy = (m.meta && m.meta.rows_without_provider_metadata) || 0;
                    const fallback = total > 0 ? Math.round((legacy / total) * 100) : 0;
                    document.getElementById('ai-req-hour').innerText = total;
                    document.getElementById('ai-latency').innerText = `${avg} ms`;
                    document.getElementById('ai-fallback-rate').innerText = `${fallback}%`;
                } catch (e) {}
            }
            async function setProvider(btn) {
                const cur = "__AI_PROVIDER__";
                const nw = cur === 'GEMINI' ? 'OLLAMA' : 'GEMINI';
                btn.innerText = 'SWITCHING...'; btn.disabled = true;
                const res = await fetch('/dashboard/settings', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({provider: nw}) });
                if (res.ok) { document.getElementById('prov-state').innerHTML = `Current Provider: <span class="text-emerald-400">${nw}</span>! Reloading...`; setTimeout(()=>location.reload(), 300); } else { alert("Failed to switch provider"); btn.innerText = 'TOGGLE ACTIVE PROVIDER'; btn.disabled = false; }
            }
            async function repair(name, incidentId) {
                const pwd = prompt("Authorized Action Required:");
                if (!pwd) return;
                const btn = document.getElementById(`repair-btn-${incidentId}`);
                if (btn) { btn.disabled = true; btn.innerText = '⏳ REPAIRING...'; }
                try {
                const res = await fetch('/dashboard/action', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({container: name, action: 'repair', incident_id: incidentId, password: pwd}) });
                const d = await res.json();
                alert(d.message || d.status);
                loadHistory();
                } catch(e) {
                   alert("Repair failed to execute: " + e.message);
                   if (btn) { btn.disabled = false; btn.innerText = '🔧 REPAIR'; }
                }
            }
            async function saveSettingsForm(btn) {
                btn.innerText = 'SAVING...'; btn.disabled = true;
                const g = document.getElementById('set-gemini').value.trim();
                const o = document.getElementById('set-ollama').value.trim();
                const res = await fetch('/dashboard/settings', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({gemini_model: g, ollama_model: o, password: DASHBOARD_PASSWORD}) });
                if (res.ok) { btn.innerText = 'SAVED ✓'; btn.classList.replace('bg-emerald-600', 'bg-emerald-400'); setTimeout(()=>location.reload(), 500); } else { alert("Failed to save models"); btn.innerText = 'SAVE MODELS'; btn.disabled = false; }
            }
            async function dismiss(incidentId) {
                const pwd = prompt("Authorized Action Required:");
                if (!pwd) return;
                try {
                    const res = await fetch('/dashboard/action', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({action: 'dismiss', incident_id: incidentId, password: pwd}) });
                    const d = await res.json();
                    if (res.ok) alert("Incident archived safely."); else alert(d.message);
                    loadHistory();
                } catch(e) { }
            }
            function openHistoryModal() {
                document.getElementById('history-modal').style.display='flex';
                filterHistory();
            }
            function filterHistory() {
                const query = (document.getElementById('hist-search').value || '').toLowerCase();
                const filtered = (window.allIncidents || []).filter(i => {
                    const idMatch = i.id && i.id.toString().includes(query);
                    const containerMatch = i.container && i.container.toLowerCase().includes(query);
                    return idMatch || containerMatch;
                });
                const container = document.getElementById('modal-content');
                if (filtered.length === 0) container.innerHTML = '<div class="text-slate-500 text-center italic py-10">No matching incidents found.</div>';
                else container.innerHTML = filtered.map(i => renderCard(i, true)).join('');
            }
            function openContainersModal() {
                document.getElementById('containers-modal').style.display = 'flex';
                document.getElementById('containers-content').innerHTML = '<div class="text-center italic text-slate-500 py-6 text-xl animate-pulse">Loading containers fast...</div>';
                fetch('/api/containers/list').then(r => r.json()).then(d => {
                    window.allContainers = (d || []);
                    filterContainers();
                });
            }
            function filterContainers() {
                const query = (document.getElementById('cont-search').value || '').toLowerCase();
                const vStatus = document.getElementById('cont-status').value;
                const rows = (window.allContainers || []);
                
                const filtered = rows.filter(c => {
                    const matchName = c.name.toLowerCase().includes(query);
                    let matchStatus = true;
                    if (vStatus === 'running') matchStatus = c.status === 'running';
                    if (vStatus === 'exited') matchStatus = c.status !== 'running';
                    return matchName && matchStatus;
                });
                
                if(filtered.length === 0) {
                   document.getElementById('containers-content').innerHTML = '<div class="text-center italic text-slate-500">No tracked containers found matching filters.</div>'; return;
                }
                document.getElementById('containers-content').innerHTML = filtered.map(c => {
                   const isRunning = c.status === 'running';
                   const b = isRunning ? 'bg-emerald-500/20 text-emerald-400 border border-emerald-500/30' : 'bg-red-500/20 text-red-500 border border-red-500/30';
                   const desc = isRunning ? 'Active & Stable' : 'Offline / Error';
                   return `<div class="glass p-4 rounded-xl border border-white/5 flex items-center justify-between">
                        <div>
                            <span class="font-bold text-slate-100 text-base flex items-center gap-2">📦 ${c.name}</span>
                            <div class="text-xs text-slate-500 mt-1">${desc}</div>
                        </div>
                        <span class="px-3 py-1 rounded-lg text-xs font-black uppercase tracking-wider ${b}">${c.status}</span>
                   </div>`;
                }).join('');
            }
            function openSettingsModal() { document.getElementById('settings-modal').style.display = 'flex'; }
            function closeModal(id) { document.getElementById(id).style.display = 'none'; }
            async function showBundle(incidentId) {
                const res = await fetch(`/api/incidents/${incidentId}/bundle`);
                const d = await res.json();
                document.getElementById('bundle-content').innerText = JSON.stringify(d, null, 2);
                document.getElementById('bundle-modal').style.display = 'flex';
            }
            function openCopilot(incidentId) {
                activeIncidentId = incidentId;
                document.getElementById('copilot-a').innerText = `Incident #${incidentId} — ask a question below.`;
                document.getElementById('copilot-modal').style.display = 'flex';
            }
            async function askCopilot() {
                const q = document.getElementById('copilot-q').value.trim();
                if (!q || !activeIncidentId) return;
                const btn = document.getElementById('copilot-ask-btn');
                btn.disabled = true; btn.innerText = '⏳ THINKING...';
                try {
                    const res = await fetch(`/api/incidents/${activeIncidentId}/chat`, { method: 'POST', headers: {'Content-Type':'application/json'}, body: JSON.stringify({message: q}) });
                    const d = await res.json();
                    const fb = d.fallback_used ? ' · fallback' : '';
                    document.getElementById('copilot-a').innerText = `Copilot (${d.provider_used || '?' }${fb}, ${d.latency_ms || '?'}ms):\n\n${d.reply || 'No response.'}`;
                } finally {
                    btn.disabled = false; btn.innerText = 'Ask Copilot';
                }
            }
            async function copyCopilotReply() {
                const txt = document.getElementById('copilot-a').innerText || '';
                try { await navigator.clipboard.writeText(txt); } catch (e) {}
            }
            async function pollLogs() {
                if (!activeLogsContainer) return;
                try {
                    const res = await fetch(`/api/containers/${encodeURIComponent(activeLogsContainer)}/logs?tail=200`);
                    if (!res.ok) throw new Error("Logs unavailable - status " + res.status);
                    const d = await res.json();
                    document.getElementById('logs-content').innerText = d.logs || d.message || 'No logs.';
                } catch (e) {
                    document.getElementById('logs-content').innerText = "Logs unavailable: " + e.message;
                }
            }
            function stopLogsPoll() { if (logsTimer) { clearInterval(logsTimer); logsTimer = null; } activeLogsContainer = null; }
            function openLogs(containerName) {
                activeLogsContainer = containerName;
                document.getElementById('logs-modal').style.display = 'flex';
                document.getElementById('logs-content').innerText = 'Loading live logs...';
                pollLogs();
                stopLogsPoll();
                activeLogsContainer = containerName;
                logsTimer = setInterval(pollLogs, 3000);
            }
            setInterval(loadStats, 3000); setInterval(loadHistory, 10000); setInterval(loadAiMetrics, 10000); loadStats(); loadHistory(); loadAiMetrics();
        </script>
    </body>
    </html>
    """
    model_txt = f"🦙 {OLLAMA_MODEL}" if AI_PROVIDER == "OLLAMA" else f"✨ {GEMINI_MODEL_NAME}"
    model_color = "text-sky-400" if not FALLBACK_MODE else "text-orange-400"
    fallback_msg = f'<span class="text-xs font-bold text-orange-500 ml-2 py-1 px-2 bg-orange-500/10 rounded-lg border border-orange-500/20 animate-pulse">⚠️ Fallback to Ollama (Gemini Limt Hit)</span>' if FALLBACK_MODE else ''
    
    gemini_color = "text-sky-400" if AI_PROVIDER == "GEMINI" else "text-slate-500"
    ollama_color = "text-sky-400" if AI_PROVIDER == "OLLAMA" else "text-slate-500"
    
    # Connection Badges
    client = get_docker_client()
    docker_status = "✅ Connected" if client else "❌ Disconnected"
    docker_color = "text-emerald-400" if client else "text-rose-400"
    
    db_conn = get_db_connection()
    db_status = "✅ DB Ready" if db_conn else "❌ DB Offline"
    db_color = "text-emerald-400" if db_conn else "text-rose-400"
    if db_conn: db_conn.close()

    return raw_html.replace("__AI_PROVIDER__", AI_PROVIDER).replace("__TOGGLE_POS__", toggle_pos).replace("__GEMINI_COLOR__", gemini_color).replace("__OLLAMA_COLOR__", ollama_color).replace("__GEMINI_MODEL__", model_txt).replace("__DOCKER_STATUS__", docker_status).replace("__DOCKER_COLOR__", docker_color).replace("__DB_STATUS__", db_status).replace("__DB_COLOR__", db_color).replace("__INIT_CPU__", init_cpu).replace("__INIT_MEM__", init_mem).replace("__INIT_NET_RX__", init_net_rx).replace("__INIT_NET_TX__", init_net_tx).replace("__INIT_TOTAL__", str(init_total)).replace("__INIT_HEALTH__", str(init_health)).replace("__INIT_RUNNING__", str(init_running)).replace("__MODEL_COLOR__", model_color).replace("__FALLBACK_MSG__", fallback_msg).replace("__RAW_GEMINI_MODEL__", GEMINI_MODEL_NAME).replace("__RAW_OLLAMA_MODEL__", OLLAMA_MODEL)

@app.route("/dashboard/action", methods=["POST"])
def dashboard_action():
    data = request.get_json()
    if data.get("password") != DASHBOARD_PASSWORD: return jsonify({"status": "error", "message": "Invalid password"}), 403
    incident_id = data.get("incident_id")
    
    if data.get("action") == "repair":
        if perform_restart(data.get("container")):
            if incident_id:
                log_incident_action(incident_id, "dashboard-user", "repair_restart", {"container": data.get("container")}, "SAFE", "SUCCESS")
            return jsonify({"status": "success", "message": "Restarted"})
        if incident_id:
            log_incident_action(incident_id, "dashboard-user", "repair_restart", {"container": data.get("container")}, "SAFE", "FAILED")
        return jsonify({"status": "error", "message": "Failed"}), 500
        
    elif data.get("action") == "dismiss":
        conn = get_db_connection()
        if not conn or not incident_id:
            return jsonify({"status": "error", "message": "DB error or missing ID"}), 500
        try:
            with conn:
                with conn.cursor() as cur:
                    cur.execute("UPDATE diagnoses SET is_dismissed = TRUE WHERE id = %s", (incident_id,))
            conn.close()
            return jsonify({"status": "success", "message": "Incident dismissed"})
        except Exception as e:
            return jsonify({"status": "error", "message": str(e)}), 500

    return jsonify({"status": "error", "message": "Unknown action"}), 400

@app.route("/history")
def history(): return jsonify(get_history(5000))

@app.route("/api/stats")
def get_stats_api(): return jsonify(get_real_stats())

@app.route("/api/ai/metrics")
def api_ai_metrics():
    conn = get_db_connection()
    if not conn:
        return jsonify({"error": "database_unavailable"}), 503
    try:
        out = {"by_provider": [], "by_diag_status": [], "latency": {}, "meta": {}}
        with conn.cursor(cursor_factory=extras.RealDictCursor) as cur:
            cur.execute("SELECT COUNT(*)::int AS total FROM diagnoses")
            out["meta"]["total_diagnoses"] = cur.fetchone()["total"]
            cur.execute("SELECT COUNT(*)::int AS n FROM diagnoses WHERE provider_used IS NULL")
            out["meta"]["rows_without_provider_metadata"] = cur.fetchone()["n"]
            cur.execute("SELECT COUNT(*)::int AS n FROM diagnoses WHERE latency_ms IS NULL")
            out["meta"]["rows_without_latency_ms"] = cur.fetchone()["n"]
            cur.execute("""
                SELECT COALESCE(provider_used, 'legacy_unlabeled') AS provider_used, COUNT(*)::int AS n,
                       AVG(latency_ms)::float AS avg_latency_ms
                FROM diagnoses GROUP BY COALESCE(provider_used, 'legacy_unlabeled')
            """)
            out["by_provider"] = [dict(r) for r in cur.fetchall()]
            cur.execute("""
                SELECT COALESCE(diag_status, 'unknown') AS diag_status, COUNT(*)::int AS n
                FROM diagnoses GROUP BY COALESCE(diag_status, 'unknown')
            """)
            out["by_diag_status"] = [dict(r) for r in cur.fetchall()]
            cur.execute("""
                SELECT AVG(latency_ms)::float AS avg_ms, MAX(latency_ms)::float AS max_ms,
                       COUNT(*)::int AS rows_used_for_avg
                FROM diagnoses WHERE latency_ms IS NOT NULL
            """)
            row = cur.fetchone()
            if row and row.get("avg_ms") is not None:
                out["latency"] = {
                    "avg_ms": row["avg_ms"],
                    "max_ms": row["max_ms"],
                    "sample_count": row["rows_used_for_avg"],
                }
        conn.close()
        out["meta"]["note"] = (
            "Rows labeled legacy_unlabeled were saved before provider/latency columns were populated. "
            "New incidents after the latest deploy record GEMINI/OLLAMA, latency_ms, and telemetry."
        )
        return jsonify(out)
    except Exception as e:
        logger.error(f"ai metrics failed: {e}")
        return jsonify({"error": str(e)}), 500

@app.route("/api/containers/<string:container_name>/logs")
def api_container_logs(container_name):
    tail = request.args.get("tail", default=200, type=int)
    tail = max(20, min(1000, tail))
    try:
        client = get_docker_client()
        if not client:
            return jsonify({"status": "error", "message": "docker unavailable"}), 503
        container = client.containers.get(container_name)
        logs = container.logs(tail=tail).decode("utf-8", errors="replace")
        return jsonify({"status": "ok", "container": container_name, "tail": tail, "logs": logs})
    except Exception as e:
        return jsonify({"status": "error", "message": str(e)}), 500

@app.route("/api/containers/list")
def api_containers_list():
    client = get_docker_client()
    if not client: return jsonify([])
    monitored = get_monitored_containers()
    lst = []
    for cn in monitored:
        try:
            c = client.containers.get(cn)
            lst.append({"name": cn, "status": c.status})
        except:
            lst.append({"name": cn, "status": "unknown"})
    return jsonify(lst)

@app.route("/api/incidents/<int:incident_id>/bundle")
def api_incident_bundle(incident_id):
    bundle = build_incident_bundle(incident_id)
    if not bundle:
        return jsonify({"error": "not_found"}), 404
    return jsonify(bundle)

@app.route("/api/incidents/<int:incident_id>/chat", methods=["POST"])
def api_incident_chat(incident_id):
    data = request.get_json(silent=True) or {}
    message = (data.get("message") or "").strip()
    if not message:
        return jsonify({"error": "message_required"}), 400
    bundle = build_incident_bundle(incident_id)
    if not bundle:
        return jsonify({"error": "not_found"}), 404
    result = run_incident_copilot(bundle, message)
    reply = result.get("text") or "No response."
    log_incident_action(incident_id, "dashboard-user", "copilot_chat", {"question": message, "reply_preview": reply[:300]}, "READ_ONLY", "SUCCESS")
    return jsonify({
        "reply": reply,
        "provider_used": result.get("provider_used"),
        "model_used": result.get("model_used"),
        "latency_ms": result.get("latency_ms"),
        "fallback_used": result.get("fallback_used", False)
    })

@app.route("/dashboard/settings", methods=["POST"])
def dashboard_settings():
    global AI_PROVIDER, GEMINI_MODEL_NAME, OLLAMA_MODEL
    data = request.json
    
    conn = get_db_connection()
    if not conn:
        return jsonify({"status": "error"}), 500
        
    try:
        with conn:
            with conn.cursor() as cur:
                if "provider" in data:
                    AI_PROVIDER = data.get("provider")
                    cur.execute("UPDATE settings SET value=%s WHERE key='ai_provider'", (AI_PROVIDER,))
                if "gemini_model" in data:
                    GEMINI_MODEL_NAME = data.get("gemini_model")
                    cur.execute("INSERT INTO settings (key, value) VALUES ('gemini_model', %s) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value", (GEMINI_MODEL_NAME,))
                if "ollama_model" in data:
                    OLLAMA_MODEL = data.get("ollama_model")
                    cur.execute("INSERT INTO settings (key, value) VALUES ('ollama_model', %s) ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value", (OLLAMA_MODEL,))
        conn.close()
        return jsonify({"status": "ok"})
    except Exception as e:
        logger.error(f"Failed to update settings in DB: {e}")
        return jsonify({"status": "error"}), 500

@app.route("/health")
def health():
    db_ok = get_db_connection() is not None
    docker_ok = get_docker_client() is not None
    return jsonify({
        "status": "ok",
        "docker": docker_ok,
        "postgres": db_ok,
        "mode": AUTO_FIX_MODE,
        "ai_provider": AI_PROVIDER
    })

def monitor_containers():
    while True:
        try:
            tm = get_monitored_containers()
            for cn in tm:
                logs = get_container_logs(cn)
                if logs and detect_errors(logs):
                    errs = detect_errors(logs)
                    if is_new_error(cn, logs, errs):
                        if not rate_limit_ok():
                            logger.warning(f"Rate limit ({MAX_DIAGNOSES_PER_HOUR}/h): skipping diagnosis for {cn}")
                            continue
                        snap = get_container_telemetry_snapshot(cn)
                        tf = {
                            "cpu_at_detection": snap.get("cpu_percent") if snap else None,
                            "mem_at_detection_mb": snap.get("mem_mb") if snap else None,
                            "net_rx_at_detection_mb": snap.get("net_rx_mb") if snap else None,
                            "net_tx_at_detection_mb": snap.get("net_tx_mb") if snap else None,
                        }
                        dx_result = get_diagnosis(cn, logs, errs, telemetry_snapshot=snap)
                        if dx_result.get("diag_status") == "failed":
                            rec = {
                                "container": cn,
                                "timestamp": get_ist_now().isoformat(),
                                "diagnosis": {
                                    "root_cause": "AI diagnosis failed (timeout or provider error)",
                                    "severity": "medium",
                                    "suggested_fix": "Verify GEMINI_API_KEY, Ollama reachability, and OLLAMA_TIMEOUT_SECONDS; check container_doctor logs.",
                                    "auto_restart_safe": False,
                                    "estimated_impact": (dx_result.get("diag_error") or "")[:500],
                                    "config_suggestions": [],
                                    "likely_recurring": True,
                                },
                                "provider_used": dx_result.get("provider_used"),
                                "model_used": dx_result.get("model_used"),
                                "latency_ms": dx_result.get("latency_ms"),
                                "fallback_used": dx_result.get("fallback_used", False),
                                "diag_status": "failed",
                                "diag_error": (dx_result.get("diag_error") or "")[:2000],
                                **tf,
                            }
                            save_diagnosis(rec)
                            record_diagnosis_event()
                            continue
                        dx = parse_diagnosis(dx_result.get("text", "{}"))
                        if not dx:
                            raw_snip = (dx_result.get("text") or "")[:1500]
                            rec = {
                                "container": cn,
                                "timestamp": get_ist_now().isoformat(),
                                "diagnosis": {
                                    "root_cause": "AI response could not be parsed as JSON",
                                    "severity": "medium",
                                    "suggested_fix": "Retry or switch model; ensure the model returns strict JSON.",
                                    "auto_restart_safe": False,
                                    "estimated_impact": "Structured diagnosis fields unavailable.",
                                    "config_suggestions": ["See diag_error / server logs for raw snippet"],
                                    "likely_recurring": True,
                                },
                                "provider_used": dx_result.get("provider_used"),
                                "model_used": dx_result.get("model_used"),
                                "latency_ms": dx_result.get("latency_ms"),
                                "fallback_used": dx_result.get("fallback_used", False),
                                "diag_status": "parse_error",
                                "diag_error": raw_snip,
                                **tf,
                            }
                            save_diagnosis(rec)
                            record_diagnosis_event()
                            continue
                        rec = {
                            "container": cn,
                            "timestamp": get_ist_now().isoformat(),
                            "diagnosis": dx,
                            "provider_used": dx_result.get("provider_used"),
                            "model_used": dx_result.get("model_used"),
                            "latency_ms": dx_result.get("latency_ms"),
                            "fallback_used": dx_result.get("fallback_used", False),
                            "diag_status": dx_result.get("diag_status", "success"),
                            "diag_error": dx_result.get("diag_error"),
                            **tf,
                        }
                        save_diagnosis(rec)
                        record_diagnosis_event()
                        send_slack_alert(cn, dx)
                        if AUTO_FIX_MODE == "AUTO" and dx.get("severity") == "high":
                            perform_restart(cn)
                        elif AUTO_FIX_MODE == "MANUAL":
                            logger.info(f"AUTO_FIX_MODE=MANUAL: Awaiting user approval via Slack/Dashboard for {cn}")
        except Exception as e:
            logger.error(f"Monitor error: {e}")
        time.sleep(CHECK_INTERVAL)

@app.route("/api/health")
def api_health():
    status = {"docker": False, "db": False, "ollama": False, "gemini": bool(GEMINI_API_KEY)}
    try:
        c = get_docker_client()
        if c: c.ping(); status["docker"] = True
    except: pass
    try:
        conn = get_db_connection()
        if conn: status["db"] = True; conn.close()
    except: pass
    try:
        res = requests.get(f"{OLLAMA_BASE_URL}/api/tags", timeout=2)
        if res.status_code == 200: 
            status["ollama"] = True
    except: pass
    return jsonify(status)

@app.route("/api/diag")
def api_diag():
    import socket
    diag = {
        "hostname": socket.gethostname(),
        "env": ["DOCKER_HOST", "OLLAMA_BASE_URL", "AI_PROVIDER"],
        "checks": {
            "docker_sock": os.path.exists("/var/run/docker.sock"),
            "internet": False,
            "ollama_reachable": False
        }
    }
    try:
        requests.get("https://google.com", timeout=2)
        diag["checks"]["internet"] = True
    except: pass
    try:
        requests.get(f"{OLLAMA_BASE_URL}/api/tags", timeout=2)
        diag["checks"]["ollama_reachable"] = True
    except: pass
    return jsonify(diag)

@app.route("/api/export")
def api_export():
    history = get_history(limit=500)
    report = [
        "========================================",
        "🩺 CONTAINER DOCTOR PRO - HEALTH REPORT",
        f"Generated At: {get_ist_now().strftime('%Y-%m-%d %H:%M:%S')} IST",
        "========================================",
        ""
    ]
    for h in history:
        d = h["diagnosis"]
        report.append(f"[{h['timestamp']}]")
        report.append(f"Container: {h['container']}")
        report.append(f"Root Cause: {d.get('root_cause')}")
        report.append(f"Severity: {d.get('severity', '').upper()}")
        report.append(f"Suggested Fix: {d.get('suggested_fix')}")
        report.append("-" * 40)
    
    return "\n".join(report), 200, {'Content-Type': 'text/plain', 'Content-Disposition': 'attachment; filename=health_report.txt'}

if __name__ == "__main__":
    load_state()
    init_db()
    # Start monitor and sync background threads
    Thread(target=monitor_containers, daemon=True).start()
    Thread(target=sync_manager, daemon=True).start()
    app.run(host="0.0.0.0", port=8080, debug=False)
