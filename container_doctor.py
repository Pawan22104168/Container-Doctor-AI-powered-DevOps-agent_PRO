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
FAILOVER_FILE = "/app/data/doctor_state.json"
IST = pytz.timezone('Asia/Kolkata')
docker_client_cache = None
health_history = [100, 100, 100, 100, 100, 100, 100, 100, 100, 100]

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
                                    INSERT INTO diagnoses (container, timestamp, root_cause, severity, suggested_fix, auto_restart_safe, estimated_impact, config_suggestions, likely_recurring)
                                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                                ''', (rec["container"], rec["timestamp"], d.get("root_cause"), d.get("severity"), d.get("suggested_fix"), d.get("auto_restart_safe", False), d.get("estimated_impact", ""), json.dumps(d.get("config_suggestions", [])), d.get("likely_recurring", False)))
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
                        id SERIAL PRIMARY KEY, container TEXT, timestamp TIMESTAMPTZ, root_cause TEXT, severity TEXT, suggested_fix TEXT, auto_restart_safe BOOLEAN, estimated_impact TEXT, config_suggestions JSONB, likely_recurring BOOLEAN
                    )
                ''')
                cur.execute('CREATE TABLE IF NOT EXISTS settings (key TEXT PRIMARY KEY, value TEXT)')
                
                # Fetch provider if it exists
                cur.execute("SELECT value FROM settings WHERE key='ai_provider'")
                row = cur.fetchone()
                if row:
                    AI_PROVIDER = row[0]
                else:
                    cur.execute('INSERT INTO settings (key, value) VALUES (%s, %s)', ("ai_provider", AI_PROVIDER))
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
                    INSERT INTO diagnoses (container, timestamp, root_cause, severity, suggested_fix, auto_restart_safe, estimated_impact, config_suggestions, likely_recurring)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
                ''', (diagnosis_record["container"], diagnosis_record["timestamp"], d.get("root_cause"), d.get("severity"), d.get("suggested_fix"), d.get("auto_restart_safe", False), d.get("estimated_impact", ""), json.dumps(d.get("config_suggestions", [])), d.get("likely_recurring", False)))
        conn.close()
    except Exception as e:
        logger.error(f"Database save failed: {e}. Adding to pending sync.")
        state["pending_sync"].append(diagnosis_record)
        save_state()

def get_history(limit=50):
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
            if c.status != "running": continue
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
        except: continue
        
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

def get_diagnosis(container_name, logs, errors):
    global FALLBACK_MODE
    prompt = f"""
    You are a DevOps expert. Analyze these logs from container '{container_name}':
    {logs}
    Detected potential errors: {errors}
    
    Return a JSON object ONLY with these fields:
    - root_cause: specific reason for failure
    - severity: 'high' or 'medium'
    - suggested_fix: clear instruction to fix
    - auto_restart_safe: boolean
    - estimated_impact: text
    - config_suggestions: list of strings
    - likely_recurring: boolean
    """
    
    logger.info(f"🧠 Requesting Diagnosis for {container_name} via {AI_PROVIDER}")
    
    if AI_PROVIDER == "GEMINI" and gemini_client:
        try:
            logger.info("📡 Sending data to Gemini Cloud API...")
            response = gemini_client.models.generate_content(model=GEMINI_MODEL_NAME, contents=prompt)
            FALLBACK_MODE = False
            logger.info(f"✅ Successfully received diagnosis response from Gemini")
            return response.text
        except Exception as e:
            logger.warning(f"⚠️ Gemini API error (rate limit/quota): {e}. Falling back to Ollama.")
            FALLBACK_MODE = True
    
    # Fallback/Default: Ollama
    try:
        logger.info(f"📡 Sending data to local Ollama API ({OLLAMA_MODEL}) at {OLLAMA_BASE_URL}...")
        res = requests.post(f"{OLLAMA_BASE_URL}/api/generate", json={
            "model": OLLAMA_MODEL,
            "prompt": prompt,
            "stream": False,
            "format": "json"
        }, timeout=30)
        
        # If we successfully use Ollama and weren't forced by a Gemini error
        if AI_PROVIDER == "OLLAMA":
            FALLBACK_MODE = False
            
        logger.info(f"✅ Successfully received diagnosis response from Ollama")
        return res.json().get("response", "{}")
    except Exception as e:
        logger.error(f"❌ Ollama API request failed: {e}")
        return "{}"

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
                <div class="flex items-center gap-3 px-4 py-3 rounded-xl text-slate-400 cursor-pointer hover:bg-white/5"><span>📦</span> Containers</div>
                <div onclick="openHistoryModal()" class="flex items-center gap-3 px-4 py-3 rounded-xl text-slate-400 cursor-pointer hover:bg-white/5"><span>🕒</span> History</div>
                <div class="flex items-center gap-3 px-4 py-3 rounded-xl text-slate-400 cursor-pointer hover:bg-white/5"><span>⚙️</span> Settings</div>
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

            <div class="mb-6"><h3 class="text-xl font-bold text-white mb-1">AI-Powered Diagnoses & Remediation</h3><p class="text-slate-500 text-sm">Active Model: <span class="__MODEL_COLOR__">__GEMINI_MODEL__</span>__FALLBACK_MSG__</p></div>

            <div id="history-container" class="space-y-6">
                <!-- Diagnoses injected here -->
            </div>
        </main>

        <div id="history-modal" style="display:none" class="fixed inset-0 bg-slate-950/80 backdrop-blur-xl items-center justify-center p-8 z-50">
            <div class="glass w-full max-w-4xl rounded-3xl flex flex-col h-[80vh] overflow-hidden border-white/10 shadow-2xl"><div class="p-8 border-b border-white/5 flex justify-between items-center"><h3 class="text-xl font-bold">🛠️ Remediation Logs</h3><button onclick="document.getElementById('history-modal').style.display='none'" class="text-2xl text-slate-400 hover:text-white">&times;</button></div><div id="modal-content" class="p-8 overflow-y-auto space-y-4"></div></div>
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
            async function loadHistory() {
                try {
                    const res = await fetch('/history');
                    const data = await res.json();
                    document.getElementById('stat-alerts').innerText = data.filter(i => i.diagnosis.severity === 'high').length;
                    const container = document.getElementById('history-container');
                    if (data.length === 0) { container.innerHTML = '<div class="glass p-12 rounded-2xl text-center italic text-slate-500">🛡️ System stable. No recent incidents detected.</div>'; return; }
                    container.innerHTML = data.slice(0, 5).map(i => {
                        const isHigh = i.diagnosis.severity === 'high';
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
                                    <div class="flex items-center gap-2 mb-1">
                                        <span class="text-slate-300 font-bold">Container: \`${i.container}\` |</span>
                                        <span class="text-slate-500 text-xs">ID: ${i.container.substring(0,6)} |</span>
                                        <span class="text-slate-300 font-bold">Status: <span class="${isHigh ? 'text-orange-500' : 'text-sky-400'} uppercase">${isHigh ? 'CRITICAL - ' + i.diagnosis.root_cause.split(':')[0] : 'Normal'}</span></span>
                                    </div>
                                    <div class="text-slate-500 text-[10px] uppercase font-bold tracking-widest">${new Date(i.timestamp).toLocaleString()}</div>
                                </div>
                                ${isHigh ? '<span class="text-orange-500 text-2xl animate-pulse">⚠️</span>' : ''}
                            </div>
                            
                            <div class="grid grid-cols-2 gap-6 mb-8">
                                <div class="text-sm"><span class="text-slate-400 font-bold uppercase text-[10px] tracking-wider">Diagnosis</span><br><p class="text-slate-300 mt-1">${i.diagnosis.root_cause}</p></div>
                                <div class="text-sm"><span class="text-slate-400 font-bold uppercase text-[10px] tracking-wider">Suggested Fix</span><br><p class="text-slate-300 mt-1">${i.diagnosis.suggested_fix}</p></div>
                                <div class="text-sm col-span-2"><span class="text-slate-400 font-bold uppercase text-[10px] tracking-wider">Impact</span><br><p class="text-slate-500 mt-1 italic">${i.diagnosis.estimated_impact || 'No immediate impact details.'}</p></div>
                            </div>
                            
                            ${configs}
                            
                            <div class="flex gap-4 mt-8">
                                <button onclick="repair('${i.container}')" class="flex items-center gap-2 px-6 py-2.5 bg-sky-500 hover:bg-sky-400 text-white rounded-lg text-xs font-black transition-all shadow-lg shadow-sky-500/20">🔧 REPAIR (Apply Fix)</button>
                                <button onclick="dismiss('${i.container}')" class="px-6 py-2.5 bg-slate-800 hover:bg-slate-700 text-slate-300 rounded-lg text-xs font-bold transition-all">✕ DISMISS</button>
                            </div>
                        </div>
                    `}).join('');
                } catch(e) {}
            }
            async function setProvider() {
                const cur = "__AI_PROVIDER__";
                const nw = cur === 'GEMINI' ? 'OLLAMA' : 'GEMINI';
                const res = await fetch('/dashboard/settings', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({provider: nw}) });
                if (res.ok) location.reload(); else alert("Failed to switch provider");
            }
            async function repair(name) {
                const pwd = prompt("Authorized Action Required:");
                if (!pwd) return;
                const res = await fetch('/dashboard/action', { method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({container: name, action: 'repair', password: pwd}) });
                const d = await res.json(); alert(d.message); loadHistory();
            }
            async function dismiss(name) {
                alert("Incident acknowledged.");
            }
            function openHistoryModal() {
                document.getElementById('history-modal').style.display='flex';
                // Copy the current diagnoses into the modal
                const html = document.getElementById('history-container').innerHTML;
                document.getElementById('modal-content').innerHTML = html;
            }
            setInterval(loadStats, 3000); setInterval(loadHistory, 10000); loadStats(); loadHistory();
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

    return raw_html.replace("__AI_PROVIDER__", AI_PROVIDER).replace("__TOGGLE_POS__", toggle_pos).replace("__GEMINI_COLOR__", gemini_color).replace("__OLLAMA_COLOR__", ollama_color).replace("__GEMINI_MODEL__", model_txt).replace("__DOCKER_STATUS__", docker_status).replace("__DOCKER_COLOR__", docker_color).replace("__DB_STATUS__", db_status).replace("__DB_COLOR__", db_color).replace("__INIT_CPU__", init_cpu).replace("__INIT_MEM__", init_mem).replace("__INIT_NET_RX__", init_net_rx).replace("__INIT_NET_TX__", init_net_tx).replace("__INIT_TOTAL__", str(init_total)).replace("__INIT_HEALTH__", str(init_health)).replace("__INIT_RUNNING__", str(init_running)).replace("__MODEL_COLOR__", model_color).replace("__FALLBACK_MSG__", fallback_msg)

@app.route("/dashboard/action", methods=["POST"])
def dashboard_action():
    data = request.get_json()
    if data.get("password") != DASHBOARD_PASSWORD: return jsonify({"status": "error", "message": "Invalid password"}), 403
    if data.get("action") == "repair":
        if perform_restart(data.get("container")): return jsonify({"status": "success", "message": "Restarted"})
        return jsonify({"status": "error", "message": "Failed"}), 500
    return jsonify({"status": "error", "message": "Unknown action"}), 400

@app.route("/history")
def history(): return jsonify(get_history(50))

@app.route("/api/stats")
def get_stats_api(): return jsonify(get_real_stats())

@app.route("/dashboard/settings", methods=["POST"])
def dashboard_settings():
    global AI_PROVIDER
    data = request.json
    
    if "provider" in data:
        # Ignore password for just switching the provider
        AI_PROVIDER = data.get("provider")
        conn = get_db_connection()
        if conn:
            try:
                with conn:
                    with conn.cursor() as cur:
                        cur.execute("UPDATE settings SET value=%s WHERE key='ai_provider'", (AI_PROVIDER,))
                conn.close()
            except Exception as e:
                logger.error(f"Failed to update provider in DB: {e}")
        return jsonify({"status": "ok"})
        
    if data.get("password") != DASHBOARD_PASSWORD: return jsonify({"status": "error"}), 403
    return jsonify({"status": "ok"})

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
                        dx_text = get_diagnosis(cn, logs, errs)
                        dx = parse_diagnosis(dx_text)
                        if dx:
                            rec = {"container": cn, "timestamp": get_ist_now().isoformat(), "diagnosis": dx}
                            save_diagnosis(rec)
                            send_slack_alert(cn, dx)
                            
                            if AUTO_FIX_MODE == "AUTO" and dx.get("severity") == "high":
                                logger.info(f"AUTO_FIX_MODE=AUTO: Automatically restarting {cn}")
                                perform_restart(cn)
                            elif AUTO_FIX_MODE == "MANUAL":
                                logger.info(f"AUTO_FIX_MODE=MANUAL: Awaiting user approval via Slack/Dashboard for {cn}")
                                # Manual approval handled via webhook/dashboard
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
