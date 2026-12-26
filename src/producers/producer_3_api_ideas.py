import sys
import requests
import time
import re
import paramiko
from datetime import datetime
from urllib3.exceptions import InsecureRequestWarning
from src.producers.delivery import producer_session, publish_batch
from config import config
from src.pipeline_topics import IDEA_TOPICS

requests.packages.urllib3.disable_warnings(InsecureRequestWarning)

PIHOLE_URL = config.PIHOLE_DNS_URL.rstrip("/")
PASSWORD = config.PIHOLE_ADM_PWD

TEST_MODE = "--test" in sys.argv
if TEST_MODE:
    print("🧪 Running in TEST MODE - no messages will be sent to Kafka")
    print("=" * 60)

SHOW_SENT_MESSAGES = True


def get_sid():
    if not PASSWORD:
        print("❌ Password not defined in config.")
        return None

    url = f"{PIHOLE_URL}/api/auth"
    headers = {"accept": "application/json", "Content-Type": "application/json"}
    payload = {"password": PASSWORD}

    try:
        response = requests.post(
            url, headers=headers, json=payload, verify=False, timeout=10
        )
        response.raise_for_status()
        data = response.json()
        sid = data.get("session", {}).get("sid")
        if sid:
            print("✅ Pi-hole authentication succeeded.")
            return sid
        else:
            print("❌ Failed to get SID.")
            return None
    except Exception as e:
        print(f"❌ Authentication error: {e}")
        return None


def request(endpoint, params=None):
    global SID
    if not SID:
        print("❌ No SID available. Run get_sid() first.")
        return None

    url = f"{PIHOLE_URL}/api{endpoint}"
    headers = {"X-FTL-SID": SID}
    full_params = {}
    if params:
        full_params.update(params)

    try:
        response = requests.get(
            url, headers=headers, params=full_params, verify=False, timeout=10
        )
        response.raise_for_status()
        return response.json()
    except Exception as e:
        print(f"❌ Error accessing {endpoint}: {e}")
        return None


def get_raspberry_uptime():
    ssh = paramiko.SSHClient()
    try:
        ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        ssh.connect(
            hostname=config.RASPBERRY_SSH_HOST,
            username=config.RASPBERRY_SSH_USER,
            password=config.RASPBERRY_SSH_PASSWORD,
            timeout=5,
            auth_timeout=5,
            banner_timeout=5,
        )
        stdin, stdout, stderr = ssh.exec_command("uptime", timeout=5)
        uptime_output = stdout.read().decode("utf-8").strip()
        uptime = re.search(r"up\s+(.*?),\s+", uptime_output).group(1).strip()
        return uptime
    except Exception as e:
        return f"Error: {e}"
    finally:
        ssh.close()


def produce_api_ideas(producer):
    global SID
    SID = get_sid()
    if not SID:
        raise RuntimeError("Pi-hole authentication failed")
    topics = IDEA_TOPICS

    while True:
        # 1. Network devices
        data = request("/network/devices")
        if data:
            devices = data.get("devices", [])
            payload = {"total_devices": len(devices)}
            if SHOW_SENT_MESSAGES:
                print(f"\n📡 Sending to {topics['network_devices']}:")
                print(f"   Total devices: {len(devices)}")
            if producer is not None:
                publish_batch(
                    producer, topics["network_devices"], [("network_devices", payload)]
                )

        # 2. Top clients
        data = request("/stats/top_clients", {"count": 5})
        if data:
            clients = data.get("clients", [])
            payload = {
                "clients": [
                    {"ip": c.get("ip"), "count": c.get("count")} for c in clients
                ]
            }
            if SHOW_SENT_MESSAGES:
                print(f"\n📡 Sending to {topics['top_clients']}:")
                for i, client in enumerate(clients):
                    print(
                        f"   {i + 1}. {client.get('ip', 'N/A')} - {client.get('count', 0)} queries"
                    )
            if producer is not None:
                publish_batch(
                    producer, topics["top_clients"], [("top_clients", payload)]
                )

        # 3. Upstream latency
        data = request("/stats/upstreams")
        if data:
            upstreams = data.get("upstreams", [])
            payload = {
                "upstreams": [
                    {
                        "name": u.get("name"),
                        "ip": u.get("ip"),
                        "avg_response": u.get("statistics", {}).get("response", 0),
                        "count": u.get("count", 0),
                    }
                    for u in upstreams
                ]
            }
            if SHOW_SENT_MESSAGES:
                print(f"\n📡 Sending to {topics['upstreams']}:")
                for upstream in upstreams:
                    name = upstream.get("name", "N/A")
                    ip = upstream.get("ip", "N/A")
                    stats = upstream.get("statistics", {})
                    avg_time = stats.get("response", "N/A")
                    count = upstream.get("count", 0)
                    print(f"   {name} ({ip}): {avg_time:.2f}ms ({count} queries)")
            if producer is not None:
                publish_batch(producer, topics["upstreams"], [("upstreams", payload)])

        # 4. FTL status
        data = request("/info/ftl")
        if data:
            ftl = data.get("ftl", {})
            db_info = ftl.get("database", {})
            payload = {
                "pid": ftl.get("pid"),
                "system_uptime": get_raspberry_uptime(),
                "cpu_percent": ftl.get("%cpu", 0),
                "memory_percent": ftl.get("%mem", 0),
                "blocked_domains": db_info.get("gravity", 0),
            }
            if SHOW_SENT_MESSAGES:
                print(f"\n📡 Sending to {topics['ftl_status']}:")
                print(f"   PID: {ftl.get('pid', 'N/A')}")
                print(f"   System Uptime: {payload['system_uptime']}")
                print(f"   CPU: {ftl.get('%cpu', 0):.2f}%")
                print(f"   Memory: {ftl.get('%mem', 0):.2f}%")
                print(f"   Database: {db_info.get('gravity', 'N/A')} blocked domains")
            if producer is not None:
                publish_batch(producer, topics["ftl_status"], [("ftl_status", payload)])

        # 5. Queries

        now = time.time()
        yesterday = now - 86400
        data = request(
            "/queries", {"from": int(yesterday), "until": int(now), "limit": 100}
        )
        if data:
            queries = data.get("queries", [])
            unique_queries = {}
            for q in queries:
                domain = q.get("domain", "N/A")
                if domain not in unique_queries:
                    unique_queries[domain] = q
            payload = {
                "queries": [
                    {
                        "domain": domain,
                        "time": datetime.fromtimestamp(q.get("time", 0)).strftime(
                            "%Y-%m-%d %H:%M:%S"
                        ),
                    }
                    for domain, q in unique_queries.items()
                ]
            }
            if SHOW_SENT_MESSAGES:
                print(f"\n📡 Sending to {topics['queries']}:")
                for i, (domain, q) in enumerate(unique_queries.items()):
                    time_unix = q.get("time", 0)
                    dt = datetime.fromtimestamp(time_unix)
                    print(f"   {i + 1}. {dt.strftime('%Y-%m-%d %H:%M:%S')} - {domain}")
            if producer is not None:
                publish_batch(producer, topics["queries"], [("queries", payload)])

        time.sleep(10)


def main():
    try:
        with producer_session(TEST_MODE) as producer:
            produce_api_ideas(producer)
    except KeyboardInterrupt:
        print("Producer interrupted.")


if __name__ == "__main__":
    main()
