import streamlit as st
import redis
import pymysql
import pika
import time
import threading
import uuid
import json
import os
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()

def get_mysql_connection():
    return pymysql.connect(
        host=os.getenv("MYSQL_HOST", "localhost"),
        port=int(os.getenv("MYSQL_PORT", 3306)),
        user=os.getenv("MYSQL_USER", "root"),
        password=os.getenv("MYSQL_PASSWORD", ""),
        database=os.getenv("MYSQL_DATABASE", "blinkit_poc")
    )

# --- UI CONFIG ---
st.set_page_config(page_title="Comprehensive Concurrency PoC", layout="wide")

st.title("Blinkit Telephony Race Condition PoC")
st.markdown("""
**The Problem:** Two API requests triggered at the exact same time create two independent telephony bridges (duplicate calls).  
**The Solution:** Choose a concurrency strategy below to see how different industry-standard architectures solve the problem.
""")
st.divider()

# --- CONNECTIONS & HEALTH CHECKS ---
@st.cache_resource
def check_services():
    services = {"redis": False, "mysql": False, "rabbitmq": False}
    
    # Redis Check
    try:
        r = redis.Redis(host=os.getenv('REDIS_HOST', 'localhost'), port=6379, db=0, decode_responses=True)
        r.ping()
        services["redis"] = True
    except:
        pass

    # MySQL Check
    try:
        conn = get_mysql_connection()
        conn.close()
        services["mysql"] = True
    except Exception as e:
        pass

    # RabbitMQ Check
    try:
        connection = pika.BlockingConnection(pika.ConnectionParameters(os.getenv('RABBITMQ_HOST', 'localhost')))
        connection.close()
        services["rabbitmq"] = True
    except:
        pass

    return services

services_status = check_services()

# UI Service Status Indicators
col1, col2, col3 = st.columns(3)
with col1:
    if services_status["redis"]: st.success("Redis: Connected")
    else: st.error("Redis: Disconnected")
with col2:
    if services_status["mysql"]: st.success("MySQL: Connected")
    else: st.error("MySQL: Disconnected")
with col3:
    if services_status["rabbitmq"]: st.success("RabbitMQ: Connected")
    else: st.error("RabbitMQ: Disconnected")

# --- APP STATE ---
if "logs" not in st.session_state:
    st.session_state.logs = []

# --- CORE LOGIC (STRATEGIES) ---

def trigger_telephony_webhook(thread_id, strategy, order_id, shared_logs):
    shared_logs.append(f"[Thread {thread_id}] Webhook triggered for Order: {order_id}")
    
    if strategy == "No Control (Buggy)":
        pass # Allow race condition
        
    elif strategy == "Redis Distributed Lock":
        r = redis.Redis(host=os.getenv('REDIS_HOST', 'localhost'), port=6379, db=0, decode_responses=True)
        lock_key = f"call_lock:{order_id}"
        if not r.set(lock_key, "locked", nx=True, ex=10):
            shared_logs.append(f"[Thread {thread_id}] Redis Lock active. Dropping duplicate request (HTTP 429).")
            return
        shared_logs.append(f"[Thread {thread_id}] Redis Lock ACQUIRED.")

    elif strategy == "MySQL Unique Constraint":
        conn = get_mysql_connection()
        cursor = conn.cursor()
        try:
            cursor.execute("INSERT INTO active_calls (order_id) VALUES (%s)", (order_id,))
            conn.commit()
            shared_logs.append(f"[Thread {thread_id}] MySQL Row Inserted (Lock Acquired).")
        except pymysql.err.IntegrityError:
            shared_logs.append(f"[Thread {thread_id}] MySQL IntegrityError: Row exists. Dropping duplicate request.")
            conn.close()
            return
        conn.close()

    elif strategy == "MySQL Optimistic Locking":
        conn = get_mysql_connection()
        cursor = conn.cursor()
        # Attempt to update from version 1 to 2
        cursor.execute("UPDATE orders SET status='calling', version=2 WHERE order_id=%s AND version=1", (order_id,))
        conn.commit()
        if cursor.rowcount == 0:
            shared_logs.append(f"[Thread {thread_id}] MySQL Optimistic Lock Failed (Version changed). Dropping request.")
            conn.close()
            return
        shared_logs.append(f"[Thread {thread_id}] MySQL Optimistic Lock ACQUIRED (Version updated to 2).")
        conn.close()

    elif strategy == "RabbitMQ Message Queue":
        connection = pika.BlockingConnection(pika.ConnectionParameters(os.getenv('RABBITMQ_HOST', 'localhost')))
        channel = connection.channel()
        channel.queue_declare(queue='telephony_queue')
        # Push message and return immediately (Fire and forget)
        channel.basic_publish(exchange='', routing_key='telephony_queue', body=json.dumps({"order_id": order_id, "thread_id": thread_id}))
        shared_logs.append(f"[Thread {thread_id}] Message published to RabbitMQ Queue.")
        connection.close()
        return # The consumer will handle the actual call

    # Simulate the actual telephony API Call (takes some time)
    shared_logs.append(f"[Thread {thread_id}] Initiating Cloud Telephony bridge...")
    time.sleep(2)
    shared_logs.append(f"[Thread {thread_id}] Call connected successfully to user!")

# --- RABBITMQ CONSUMER THREAD ---
# A tiny in-memory cache to prevent processing the same order twice in the consumer
processed_orders = set()

def rabbitmq_consumer(shared_logs):
    try:
        connection = pika.BlockingConnection(pika.ConnectionParameters(os.getenv('RABBITMQ_HOST', 'localhost')))
        channel = connection.channel()
        channel.queue_declare(queue='telephony_queue')
        
        messages_processed = 0

        def callback(ch, method, properties, body):
            nonlocal messages_processed
            data = json.loads(body)
            order_id = data['order_id']
            producer_thread = data['thread_id']
            
            if order_id in processed_orders:
                shared_logs.append(f"[RabbitMQ Consumer] Found duplicate message for {order_id} from Thread {producer_thread}. IGNORING.")
            else:
                processed_orders.add(order_id)
                shared_logs.append(f"[RabbitMQ Consumer] Processing message from Thread {producer_thread}. Initiating call...")
                time.sleep(2)
                shared_logs.append(f"[RabbitMQ Consumer] Call connected successfully to user for order {order_id}!")
                
            # Acknowledge the message so it's removed from queue
            ch.basic_ack(delivery_tag=method.delivery_tag)
            
            # Stop consuming after processing 2 messages for the demo
            messages_processed += 1
            if messages_processed >= 2:
                channel.stop_consuming()

        channel.basic_consume(queue='telephony_queue', on_message_callback=callback)
        channel.start_consuming()
    except Exception as e:
        shared_logs.append(f"[RabbitMQ Consumer Error]: {e}")

# --- UI CONTROLS ---
st.divider()

strategies = [
    "No Control (Buggy)",
    "Redis Distributed Lock",
    "MySQL Unique Constraint",
    "MySQL Optimistic Locking",
    "RabbitMQ Message Queue"
]

strategy = st.selectbox("Select Concurrency Control Strategy", strategies)

if st.button("Simulate Concurrent Webhook (Race Condition)", use_container_width=True):
    st.session_state.logs = [] # clear logs
    order_id = str(uuid.uuid4())[:8] 
    
    # Pre-setup for Optimistic Locking
    if strategy == "MySQL Optimistic Locking" and services_status["mysql"]:
        conn = get_mysql_connection()
        cursor = conn.cursor()
        cursor.execute("INSERT INTO orders (order_id, status, version) VALUES (%s, 'pending', 1)", (order_id,))
        conn.commit()
        conn.close()
    
    # We use a SINGLE shared list for all threads. 
    # Python lists are thread-safe for simple .append() operations due to the GIL.
    # This guarantees strict chronological order of events!
    shared_logs = []
    
    # Start consumer if RabbitMQ is selected
    consumer_thread = None
    if strategy == "RabbitMQ Message Queue" and services_status["rabbitmq"]:
        processed_orders.clear() # clear cache for new run
        consumer_thread = threading.Thread(target=rabbitmq_consumer, args=(shared_logs,))
        consumer_thread.start()
        time.sleep(0.5) # Give consumer a moment to start
    
    thread1 = threading.Thread(target=trigger_telephony_webhook, args=(1, strategy, order_id, shared_logs))
    thread2 = threading.Thread(target=trigger_telephony_webhook, args=(2, strategy, order_id, shared_logs))
    
    thread1.start()
    thread2.start()
    
    thread1.join()
    thread2.join()
    
    if consumer_thread:
        # Wait a bit for the consumer to process both messages before refreshing UI
        time.sleep(3)
    
    st.session_state.logs.extend(shared_logs)
    st.session_state.logs.append(f"----- Simulation Complete for Order {order_id} -----")
    
    st.rerun()

st.divider()

# --- LOG VIEWER ---
st.subheader("Live System Logs")
log_container = st.container(height=300)
with log_container:
    for log in st.session_state.logs:
        st.code(log, language="log")

st.sidebar.markdown("### Controls")
if st.sidebar.button("Clear Logs"):
    st.session_state.logs = []
    st.rerun()
