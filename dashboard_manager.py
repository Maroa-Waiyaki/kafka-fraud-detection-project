import streamlit as st
import subprocess
import psycopg2
import os
import sys
import time

# --- ENVIRONMENT CONFIGURATION ---
# Dynamically identifies the Python executable from your frd_env
PYTHON_EXE = sys.executable 

st.set_page_config(
    page_title="Pipeline Command Center",
    page_icon="🛡️",
    layout="wide"
)

# Custom CSS for a professional look
st.markdown("""
    <style>
    .stButton>button { width: 100%; border-radius: 5px; height: 3em; background-color: #f0f2f6; }
    .stButton>button:hover { border: 1px solid #ff4b4b; }
    .status-active { color: #28a745; font-weight: bold; }
    .status-inactive { color: #dc3545; font-weight: bold; }
    </style>
    """, unsafe_allow_html=True)

st.title("🛡️ Kafka Fraud Pipeline Command Center")
st.markdown(f"**Current Virtual Environment:** `{PYTHON_EXE}`")

# --- DATABASE ACTIONS ---
def reset_database():
    try:
        conn = psycopg2.connect(
            host="127.0.0.1", 
            database="fraud_db",
            user="user", 
            password="password", 
            port="5433"
        )
        cur = conn.cursor()
        # Truncate cleans tables and restarts auto-incrementing IDs
        cur.execute("TRUNCATE TABLE fraud_alerts, all_transactions RESTART IDENTITY;")
        conn.commit()
        cur.close()
        conn.close()
        st.success("🔥 Database wiped clean! System ready for fresh data.")
    except Exception as e:
        st.error(f"❌ Database Error: {e}")

# --- PROCESS MANAGEMENT ---
if 'processes' not in st.session_state:
    st.session_state.processes = {}

def start_service(name, path):
    # Defensive check: Is it already running?
    proc = st.session_state.processes.get(name)
    is_running = proc is not None and hasattr(proc, 'poll') and proc.poll() is None

    if not is_running:
        try:
            # Launching script using the venv Python
            proc = subprocess.Popen(
                [PYTHON_EXE, path], 
                creationflags=subprocess.CREATE_NEW_PROCESS_GROUP if os.name == 'nt' else 0,
                stdout=subprocess.DEVNULL, # Suppress output to prevent buffer hangs
                stderr=subprocess.DEVNULL
            )
            st.session_state.processes[name] = proc
            st.toast(f"🚀 {name} started successfully.")
        except Exception as e:
            st.error(f"Failed to launch {name}: {e}")
    else:
        st.warning(f"{name} is already active.")

def stop_service(name):
    proc = st.session_state.processes.get(name)
    if proc is not None and hasattr(proc, 'poll') and proc.poll() is None:
        try:
            if os.name == 'nt':
                # Forcefully kill the process tree on Windows
                subprocess.run(["taskkill", "/F", "/T", "/PID", str(proc.pid)], capture_output=True)
            else:
                proc.terminate()
            
            st.session_state.processes[name] = None
            st.toast(f"🛑 {name} stopped.")
        except Exception as e:
            st.error(f"Error stopping {name}: {e}")
    else:
        st.session_state.processes[name] = None

# --- UI LAYOUT ---
col1, col2 = st.columns([2, 1])

with col1:
    st.header("⚙️ Service Management")
    
    # Define the 4 components of our pipeline
    services = [
        ("Producer", "producers/producer.py"),
        ("Fraud Detector", "processors/fraud_detector.py"),
        ("DB Alert Sink", "processors/db_sink.py"),
        ("All Tx Sink", "processors/all_transactions_sink.py")
    ]

    for name, path in services:
        # Check current status for UI rendering
        proc = st.session_state.processes.get(name)
        is_running = proc is not None and hasattr(proc, 'poll') and proc.poll() is None
        
        with st.container(border=True):
            c1, c2, c3 = st.columns([2, 1, 1])
            
            status_class = "status-active" if is_running else "status-inactive"
            status_text = "ACTIVE" if is_running else "INACTIVE"
            
            c1.markdown(f"### {name}")
            c1.markdown(f"Status: <span class='{status_class}'>{status_text}</span>", unsafe_allow_html=True)
            
            if c2.button(f"Start", key=f"start_{name}", disabled=is_running):
                start_service(name, path)
                time.sleep(0.5) 
                st.rerun()
                
            if c3.button(f"Stop", key=f"stop_{name}", disabled=not is_running):
                stop_service(name)
                st.rerun()

with col2:
    st.header("🧹 Data Control")
    st.info("Stop all services before wiping data for safety.")
    if st.button("🗑️ Wipe All Database Data", type="primary"):
        # Automatically stop all services to release file locks
        for name in [s[0] for s in services]:
            stop_service(name)
        reset_database()
    
    st.divider()
    st.header("🐳 Infrastructure")
    if st.button("Check Docker Containers"):
        try:
            res = subprocess.check_output(["docker", "ps", "--format", "table {{.Names}}\t{{.Status}}"]).decode()
            st.code(res)
        except Exception:
            st.error("Is Docker running?")

st.sidebar.title("System Architecture")
st.sidebar.markdown("""
- **Source:** Python/Faker
- **Stream:** Apache Kafka
- **Engine:** Real-time Logic
- **Storage:** PostgreSQL
- **Viz:** Grafana / pgAdmin
""")