import sys
import requests
import json
import time
from urllib3.exceptions import InsecureRequestWarning
from src.producers.delivery import producer_session, publish_batch
from config import config
from src.pipeline_topics import LOG_TOPICS

requests.packages.urllib3.disable_warnings(InsecureRequestWarning)

PIHOLE_URL = config.PIHOLE_BASE_URL.rstrip("/")
PASSWORD = config.PIHOLE_ADM_PWD

TEST_MODE = "--test" in sys.argv

if TEST_MODE:
    print("🧪 Running in TEST MODE - no messages will be sent to Kafka")
    print("=" * 60)

# ============================================================
# DISPLAY OPTION
# ============================================================
SHOW_SENT_MESSAGES = True  # Set to False to disable


def get_sid():
    if not PASSWORD:
        print("❌ Password not defined in config.")
        return None

    url = f"{PIHOLE_URL}/auth"
    headers = {"accept": "application/json", "Content-Type": "application/json"}
    payload = {"password": PASSWORD}

    for attempt in range(3):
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
        except requests.exceptions.RequestException as e:
            print(f"⚠️ Attempt {attempt + 1}: Error - {e}")
        time.sleep(2)

    print("❌ Failed to obtain SID.")
    return None


def get_logs(endpoint, sid, nextID=None):
    url = f"{PIHOLE_URL}{endpoint}"
    params = {}
    if nextID is not None:
        params["nextID"] = nextID

    try:
        response = requests.get(
            url, headers={"X-FTL-SID": sid}, params=params, verify=False, timeout=10
        )
        response.raise_for_status()
        return response.json()
    except requests.exceptions.RequestException as e:
        print(f"❌ Error accessing {endpoint}: {e}")
        return None


def publish_page(producer, endpoint, page, next_ids):
    topic = LOG_TOPICS[endpoint]
    entries = page["log"]
    if SHOW_SENT_MESSAGES:
        for entry in entries:
            print(f"Sending to {topic}: {json.dumps(entry)}")
    if producer is not None:
        records = [(str(entry.get("timestamp")), entry) for entry in entries]
        publish_batch(producer, topic, records)
    next_ids[endpoint] = page.get("nextID", next_ids[endpoint] + 1)


def produce_logs(producer):
    sid = get_sid()
    if not sid:
        raise RuntimeError("Pi-hole authentication failed")

    next_ids = dict.fromkeys(LOG_TOPICS, 0)
    while True:
        for endpoint in LOG_TOPICS:
            page = get_logs(endpoint, sid, next_ids[endpoint])
            if page and page.get("log"):
                publish_page(producer, endpoint, page, next_ids)
            elif SHOW_SENT_MESSAGES:
                print(f"No new logs for {endpoint}. Waiting...")
        time.sleep(5)


def main():
    try:
        with producer_session(TEST_MODE) as producer:
            produce_logs(producer)
    except KeyboardInterrupt:
        print("Producer interrupted.")


if __name__ == "__main__":
    main()
