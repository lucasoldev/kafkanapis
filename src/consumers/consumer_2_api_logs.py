import sys
from datetime import datetime
from src.pipeline_topics import LOG_TOPICS

from config import config
from src.consumers.processing import consume

TEST_MODE = "--test" in sys.argv
SHOW_RECEIVED_MESSAGES = True


def insert_log(cur, data, endpoint):
    # Converts the Unix timestamp to TIMESTAMP
    timestamp = datetime.fromtimestamp(data.get("timestamp")).strftime(
        "%Y-%m-%d %H:%M:%S"
    )

    cur.execute(
        """
        INSERT INTO api_logs (timestamp, message, prio, origin)
        VALUES (%s, %s, %s, %s)
    """,
        (timestamp, data.get("message"), data.get("prio"), endpoint),
    )


def handle(cur, data, source):
    endpoint = source.rsplit(".", 1)[-1]
    if SHOW_RECEIVED_MESSAGES:
        print(f"\n📥 Received from {source}:")
        print(f"   Timestamp: {data.get('timestamp', 'N/A')}")
        print(f"   Message: {data.get('message', 'N/A')}")
        print(f"   Priority: {data.get('prio', 'N/A')}")
        print(f"   Origin: {endpoint}")
    if cur is not None:
        insert_log(cur, data, endpoint)


def main():
    consume(
        list(LOG_TOPICS.values()),
        "api-logs-consumer-group",
        config.PIHOLE_DB_API_LOGS,
        handle,
        TEST_MODE,
    )


if __name__ == "__main__":
    main()
