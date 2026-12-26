import sys
from datetime import datetime
import json
import time

from config import config
from src.consumers.processing import consume

TEST_MODE = "--test" in sys.argv
SHOW_RECEIVED_MESSAGES = True


def ensure_tables(cur):
    """Create table for public API results if it doesn't exist."""
    cur.execute("""
        CREATE TABLE IF NOT EXISTS public_apis_results (
            id SERIAL PRIMARY KEY,
            api_id INTEGER,
            site_name TEXT,
            url TEXT,
            endpoint TEXT,
            result TEXT,
            result_size INTEGER,
            result_type TEXT,
            timestamp TIMESTAMP,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)


# ============================================================
# Insert function
# ============================================================
def insert_result(cur, data):
    """Insert a single API result into the database."""

    # Get data from the message
    api_id = data.get("api_id")
    site_name = data.get("site_name")
    url = data.get("url")
    endpoint = data.get("endpoint")
    result = data.get("result")
    timestamp = datetime.fromtimestamp(data.get("timestamp", time.time()))

    # Determine result type and size
    result_str = json.dumps(result) if isinstance(result, (dict, list)) else str(result)
    result_size = len(result_str)
    result_type = type(result).__name__

    cur.execute(
        """
        INSERT INTO public_apis_results (api_id, site_name, url, endpoint, result, result_size, result_type, timestamp)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
    """,
        (
            api_id,
            site_name,
            url,
            endpoint,
            result_str,
            result_size,
            result_type,
            timestamp,
        ),
    )


# ============================================================
# Main consumer loop
# ============================================================


def handle(cur, data, source):
    if SHOW_RECEIVED_MESSAGES:
        print(f"\n📥 Received from {config.PUBLIC_APIS_TOPIC}:")
        print(f"   API: {data.get('site_name')}")
        print(f"   Endpoint: {data.get('endpoint')}")
        print(f"   Result type: {type(data.get('result')).__name__}")
        print(f"   Result size: {len(str(data.get('result')))} characters")
        print(f"   Timestamp: {data.get('timestamp')}")
    if cur is not None:
        insert_result(cur, data)


def main():
    consume(
        [config.PUBLIC_APIS_TOPIC],
        "public-apis-consumer-group",
        config.DB_PUBLIC_APIS,
        handle,
        TEST_MODE,
        setup=ensure_tables,
    )


if __name__ == "__main__":
    main()
