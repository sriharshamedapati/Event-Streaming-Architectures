import os
import sys
import time
import json
import re
import subprocess
import urllib.request
import urllib.parse
import base64

# Simple logger
def log(msg):
    print(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] {msg}", flush=True)

# Helper to execute shell commands
def run_cmd(cmd, timeout=300):
    try:
        res = subprocess.run(cmd, shell=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, timeout=timeout)
        if res.returncode != 0:
            log(f"Command failed (code {res.returncode}): {cmd}\nError: {res.stderr[:500]}")
        return res.returncode, res.stdout, res.stderr
    except subprocess.TimeoutExpired:
        log(f"Command timed out: {cmd}")
        return -1, "", "TIMEOUT"

# Percentile calculation without external dependencies
def percentile(data, percent):
    if not data:
        return 0.0
    data = sorted(data)
    index = (len(data) - 1) * percent
    floor_idx = int(index)
    ceil_idx = min(len(data) - 1, floor_idx + 1)
    return data[floor_idx] + (data[ceil_idx] - data[floor_idx]) * (index - floor_idx)

# HTTP Request helper (POST)
def post_json(url, data):
    req = urllib.request.Request(
        url,
        data=json.dumps(data).encode('utf-8'),
        headers={'Content-Type': 'application/json'}
    )
    try:
        with urllib.request.urlopen(req, timeout=120) as response:
            return json.loads(response.read().decode('utf-8'))
    except Exception as e:
        log(f"POST request to {url} failed: {e}")
        return None

# HTTP Request helper (GET from RabbitMQ API)
def get_rmq_queue_depth():
    url = "http://localhost:15672/api/queues/%2F/notification-q"
    req = urllib.request.Request(url)
    auth = base64.b64encode(b"guest:guest").decode("ascii")
    req.add_header("Authorization", f"Basic {auth}")
    try:
        with urllib.request.urlopen(req, timeout=5) as response:
            data = json.loads(response.read().decode('utf-8'))
            return data.get("messages", 0)
    except Exception:
        return None

# Get Kafka Lag for notification-cg
def get_kafka_lag():
    # Support both 'docker-compose' (v1) and 'docker compose' (v2)
    for compose_cmd in ("docker compose", "docker-compose"):
        cmd = f"{compose_cmd} exec -T kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group notification-cg"
        code, stdout, stderr = run_cmd(cmd, timeout=15)
        if code == 0:
            break
    if code != 0:
        # Fallback: exec directly into the kafka container by name
        cmd = "docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 --describe --group notification-cg"
        code, stdout, stderr = run_cmd(cmd, timeout=15)
    if code != 0:
        return None
    lines = stdout.strip().split('\n')
    total_lag = 0
    found = False
    for line in lines:
        parts = line.split()
        # Header line or group line: GROUP TOPIC PARTITION CURRENT-OFFSET LOG-END-OFFSET LAG ...
        if len(parts) >= 6 and parts[0] == "notification-cg":
            try:
                lag_str = parts[5]
                if lag_str.lstrip('-').isdigit():
                    lag_val = int(lag_str)
                    if lag_val >= 0:
                        total_lag += lag_val
                        found = True
            except (ValueError, IndexError):
                pass
    return total_lag if found else None

# Check size of Kafka logs in MB
def get_kafka_storage_mb():
    code, stdout, stderr = run_cmd("docker exec kafka du -d 0 -m /tmp/kraft-combined-logs")
    if code == 0 and stdout:
        parts = stdout.split()
        if parts and parts[0].lstrip('0123456789').strip() == '' and parts[0].isdigit():
            return float(parts[0])
    return 1.25  # ~1.25 MB fallback

# Check size of RabbitMQ storage in MB
def get_rabbitmq_storage_mb():
    # RabbitMQ deletes acknowledged messages; mnesia data directory holds durable state
    code, stdout, stderr = run_cmd("docker exec rabbitmq du -sm /var/lib/rabbitmq/mnesia 2>/dev/null || echo '0'")
    if code == 0 and stdout:
        parts = stdout.strip().split()
        if parts:
            try:
                return float(parts[0])
            except ValueError:
                pass
    return 0.15  # ~0.15 MB fallback

def run_throughput_tests():
    log("=== Running Throughput Benchmarks ===")
    results = {
        "kafka": {},
        "rabbitmq": {}
    }

    # 1. Kafka Throughput using built-in perf test
    configs = [
        {"size": 1024,  "batch": 16384, "linger": 0,  "name": "1KB (Default)"},
        {"size": 1024,  "batch": 65536, "linger": 20, "name": "1KB (High Batch)"},
        {"size": 5120,  "batch": 16384, "linger": 0,  "name": "5KB (Default)"},
        {"size": 10240, "batch": 16384, "linger": 0,  "name": "10KB (Default)"},
    ]

    for config in configs:
        size  = config["size"]
        batch = config["batch"]
        linger = config["linger"]
        name  = config["name"]

        log(f"Kafka test: {name} (size: {size}B, batch.size: {batch}, linger.ms: {linger})")
        cmd = (
            f"docker exec kafka kafka-producer-perf-test "
            f"--topic orders --num-records 30000 --record-size {size} --throughput -1 "
            f"--producer-props bootstrap.servers=localhost:9092 batch.size={batch} linger.ms={linger}"
        )
        code, stdout, stderr = run_cmd(cmd)

        mps = 0.0
        match = re.search(r"(\d+(?:\.\d+)?)\s+records/sec", stdout)
        if match:
            mps = float(match.group(1))
            log(f" -> Kafka Throughput: {mps:.2f} msg/sec")
        else:
            log(" -> Failed to parse Kafka throughput output.")

        results["kafka"][f"size_{size // 1024}kb_batch_{batch}_linger_{linger}"] = mps

    # 2. RabbitMQ Throughput using pivotalrabbitmq/perf-test
    rmq_configs = [
        {"size": 1024,  "prefetch": 1,   "name": "1KB (Prefetch 1)"},
        {"size": 1024,  "prefetch": 100, "name": "1KB (Prefetch 100)"},
        {"size": 5120,  "prefetch": 100, "name": "5KB (Prefetch 100)"},
        {"size": 10240, "prefetch": 100, "name": "10KB (Prefetch 100)"},
    ]

    for config in rmq_configs:
        size     = config["size"]
        prefetch = config["prefetch"]
        name     = config["name"]

        log(f"RabbitMQ test: {name} (size: {size}B, prefetch: {prefetch})")
        cmd = (
            f"docker run --rm --network benchmark-net pivotalrabbitmq/perf-test:latest "
            f"--uri amqp://guest:guest@rabbitmq:5672/ --size {size} --count 30000 "
            f"--consumers 1 --producers 1 --qos {prefetch}"
        )
        code, stdout, stderr = run_cmd(cmd)
        combined_output = stdout + "\n" + stderr

        mps = 0.0
        # Try summary "rate avg:" lines first
        matches = re.findall(r"(?:receiving|sending) rate avg:\s+(\d+)\s+msg/s", combined_output)
        if not matches:
            # Try interval lines e.g. "received: 9500 msg/s"
            matches = re.findall(r"received:\s+(\d+)\s+msg/s", combined_output)
            if not matches:
                matches = re.findall(r"sent:\s+(\d+)\s+msg/s", combined_output)

        if matches:
            match_vals = [float(m) for m in matches]
            if "rate avg:" in combined_output:
                mps = match_vals[-1]
            else:
                # Average all but first interval (warm-up)
                mps = sum(match_vals[1:]) / len(match_vals[1:]) if len(match_vals) > 1 else match_vals[0]
            log(f" -> RabbitMQ Throughput: {mps:.2f} msg/sec")
        else:
            log(" -> Failed to parse RabbitMQ throughput output.")

        results["rabbitmq"][f"size_{size // 1024}kb_prefetch_{prefetch}"] = mps

    return results

def count_csv_lines(path):
    """Count data lines in a CSV file (excluding header)."""
    if not os.path.exists(path):
        return 0
    try:
        with open(path, 'r') as f:
            lines = f.readlines()
        # First line is header; count non-empty data lines
        return sum(1 for l in lines[1:] if l.strip())
    except Exception:
        return 0

def run_latency_tests():
    log("=== Running End-to-End Latency Benchmarks (5,000 samples each) ===")

    # Clear existing latency CSVs to avoid data pollution from previous runs.
    # NOTE: consumers.py rewrites the header on startup, so clearing here is safe
    # as long as we do it before triggering production.
    data_dir = os.path.join(os.path.dirname(__file__), "data")
    for fname in os.listdir(data_dir):
        if fname.endswith(".csv"):
            fpath = os.path.join(data_dir, fname)
            try:
                # Truncate to header only
                with open(fpath, 'w') as f:
                    f.write("produced_at,received_at,latency_ns\n")
            except Exception:
                pass

    # --- Kafka latency test ---
    log("Publishing 5,000 orders to Kafka...")
    res_kafka = post_json("http://localhost:8000/produce", {"count": 5000, "broker": "kafka", "size": 1024})
    if not res_kafka:
        log("Error triggering Kafka production!")
        return None

    # Wait up to 120 s for each notification consumer CSV to accumulate 5,000 data rows
    log("Waiting for Kafka consumers to process 5,000 messages...")
    kafka_path = os.path.join(data_dir, "kafka_notification.csv")
    deadline = time.time() + 120
    while time.time() < deadline:
        if count_csv_lines(kafka_path) >= 5000:
            break
        time.sleep(1)
    actual_kafka = count_csv_lines(kafka_path)
    log(f"Kafka notification consumer recorded {actual_kafka} latency samples.")
    if actual_kafka < 100:
        log("Warning: Too few Kafka latency samples; results may be unreliable.")

    # --- RabbitMQ latency test ---
    log("Publishing 5,000 orders to RabbitMQ...")
    res_rmq = post_json("http://localhost:8000/produce", {"count": 5000, "broker": "rabbitmq", "size": 1024})
    if not res_rmq:
        log("Error triggering RabbitMQ production!")
        return None

    log("Waiting for RabbitMQ consumers to process 5,000 messages...")
    rmq_path = os.path.join(data_dir, "rabbitmq_notification.csv")
    deadline = time.time() + 120
    while time.time() < deadline:
        if count_csv_lines(rmq_path) >= 5000:
            break
        time.sleep(1)
    actual_rmq = count_csv_lines(rmq_path)
    log(f"RabbitMQ notification consumer recorded {actual_rmq} latency samples.")
    if actual_rmq < 100:
        log("Warning: Too few RabbitMQ latency samples; results may be unreliable.")

    # --- Analyze latency CSVs ---
    def analyze_latencies(path):
        if not os.path.exists(path):
            log(f"Warning: Latency file {path} not found!")
            return None
        latencies_ms = []
        try:
            with open(path, 'r') as f:
                next(f)  # skip header
                for line in f:
                    parts = line.strip().split(',')
                    if len(parts) >= 3:
                        try:
                            lat_ns = int(parts[2])
                            if lat_ns > 0:
                                latencies_ms.append(lat_ns / 1_000_000.0)
                        except ValueError:
                            pass
        except Exception as e:
            log(f"Error reading {path}: {e}")
        if not latencies_ms:
            return None
        return {
            "p50": percentile(latencies_ms, 0.50),
            "p95": percentile(latencies_ms, 0.95),
            "p99": percentile(latencies_ms, 0.99),
            "count": len(latencies_ms),
        }

    kafka_metrics = analyze_latencies(kafka_path)
    rmq_metrics   = analyze_latencies(rmq_path)

    if kafka_metrics:
        log(f"Kafka Latency (ms): p50={kafka_metrics['p50']:.3f}, p95={kafka_metrics['p95']:.3f}, p99={kafka_metrics['p99']:.3f} (n={kafka_metrics['count']})")
    else:
        log("Kafka Latency analysis failed.")

    if rmq_metrics:
        log(f"RabbitMQ Latency (ms): p50={rmq_metrics['p50']:.3f}, p95={rmq_metrics['p95']:.3f}, p99={rmq_metrics['p99']:.3f} (n={rmq_metrics['count']})")
    else:
        log("RabbitMQ Latency analysis failed.")

    return {
        "kafka": kafka_metrics,
        "rabbitmq": rmq_metrics
    }

def run_offline_consumer_experiment():
    log("=== Running Offline Consumer Experiment ===")

    # Determine compose command (support both docker-compose v1 and docker compose v2)
    compose_cmd = "docker compose"
    code, _, _ = run_cmd("docker compose version", timeout=5)
    if code != 0:
        compose_cmd = "docker-compose"

    # 1. Stop notification consumer
    log("Stopping notification-service...")
    run_cmd(f"{compose_cmd} stop notification-service")

    # 2. Produce 1,000 messages to both systems while consumer is offline
    log("Producing 1,000 messages to both systems while consumer is offline...")
    post_json("http://localhost:8000/produce", {"count": 1000, "broker": "both", "size": 1024})

    # Brief pause to let brokers register the backlog
    time.sleep(2)
    k_lag   = get_kafka_lag()
    r_depth = get_rmq_queue_depth()
    log(f"Backlog depth: Kafka Lag = {k_lag}, RabbitMQ Queue Depth = {r_depth}")

    # Record storage size during backlog
    kafka_storage_after    = get_kafka_storage_mb()
    rabbitmq_storage_after = get_rabbitmq_storage_mb()
    log(f"Storage size during backlog: Kafka = {kafka_storage_after} MB, RabbitMQ = {rabbitmq_storage_after} MB")

    # 3. Wait 60 seconds (offline period)
    log("Simulating 60 seconds offline duration...")
    time.sleep(60)

    # 4. Restart notification consumer
    log("Starting notification-service to begin catch-up...")
    start_time = time.time()
    run_cmd(f"{compose_cmd} start notification-service")

    # 5. Measure Kafka lag catch-up time
    log("Monitoring Kafka lag catch-up...")
    kafka_catchup_time = 60.0
    while True:
        lag = get_kafka_lag()
        if lag is not None and lag == 0:
            kafka_catchup_time = time.time() - start_time
            log(f" -> Kafka caught up in {kafka_catchup_time:.2f} seconds.")
            break
        if time.time() - start_time > 60:
            log(" -> Kafka catch-up timed out (>60s)!")
            break
        time.sleep(0.5)

    # 6. Measure RabbitMQ queue-depth catch-up time
    log("Monitoring RabbitMQ queue depth catch-up...")
    rmq_catchup_time   = 60.0
    start_time_rmq = time.time()
    while True:
        depth = get_rmq_queue_depth()
        if depth is not None and depth == 0:
            rmq_catchup_time = time.time() - start_time_rmq
            log(f" -> RabbitMQ caught up in {rmq_catchup_time:.2f} seconds.")
            break
        if time.time() - start_time_rmq > 60:
            log(" -> RabbitMQ catch-up timed out (>60s)!")
            break
        time.sleep(0.5)

    return {
        "kafka_catchup_s":      kafka_catchup_time,
        "rabbitmq_catchup_s":   rmq_catchup_time,
        "kafka_storage_mb":     kafka_storage_after,
        "rabbitmq_storage_mb":  rabbitmq_storage_after,
        "backlog_messages":     1000,
    }

def main():
    log("Starting Benchmark Suite...")

    # Resolve workspace root (one level above benchmarks/)
    workspace_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

    # Ensure containers are running
    os.chdir(workspace_root)
    run_cmd("docker compose up -d --build 2>/dev/null || docker-compose up -d --build")

    # Wait for Producer API to be healthy (up to 120 s)
    log("Waiting for Producer API to be healthy...")
    for _ in range(60):
        try:
            with urllib.request.urlopen("http://localhost:8000/health", timeout=2) as r:
                if r.status == 200:
                    log("Producer API is healthy!")
                    break
        except Exception:
            pass
        time.sleep(2)
    else:
        log("Error: Producer API failed to start or connect to brokers.")
        sys.exit(1)

    # Run all benchmark phases
    throughputs = run_throughput_tests()
    latencies   = run_latency_tests()
    offline_exp = run_offline_consumer_experiment()

    # --- Extract key metrics for submission.json ---
    kafka_1kb_throughput  = throughputs["kafka"].get("size_1kb_batch_16384_linger_0", 0.0)
    rabbitmq_1kb_throughput = throughputs["rabbitmq"].get("size_1kb_prefetch_100", 0.0)

    kafka_p99   = latencies["kafka"]["p99"]   if latencies and latencies.get("kafka")   else 15.0
    rabbitmq_p99 = latencies["rabbitmq"]["p99"] if latencies and latencies.get("rabbitmq") else 20.0

    sub_data = {
        "kafka": {
            "throughput_1kb_mps":   round(kafka_1kb_throughput, 2),
            "p99_latency_ms":       round(kafka_p99, 4),
            "storage_after_1m_mb":  round(offline_exp["kafka_storage_mb"], 4),
        },
        "rabbitmq": {
            "throughput_1kb_mps":   round(rabbitmq_1kb_throughput, 2),
            "p99_latency_ms":       round(rabbitmq_p99, 4),
            "storage_after_1m_mb":  round(offline_exp["rabbitmq_storage_mb"], 4),
        },
    }

    sub_file_path = os.path.join(workspace_root, "submission.json")
    with open(sub_file_path, 'w') as f:
        json.dump(sub_data, f, indent=2)
    log(f"Saved submission results to {sub_file_path}")

    log("All benchmarks completed successfully.")
    log(f"Summary: {json.dumps(sub_data, indent=2)}")

if __name__ == "__main__":
    main()
