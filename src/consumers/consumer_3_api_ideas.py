import sys
from datetime import datetime
import json
from src.pipeline_topics import IDEA_TOPICS

from config import config
from src.consumers.processing import consume

TEST_MODE = "--test" in sys.argv
SHOW_RECEIVED_MESSAGES = True


def ensure_tables(cur):
    """Create tables for each topic if they don't exist."""

    # 1. Network devices
    cur.execute("""
        CREATE TABLE IF NOT EXISTS ideas_network_devices (
            id SERIAL PRIMARY KEY,
            timestamp TIMESTAMP,
            total_devices INTEGER,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)

    # 2. Top clients
    cur.execute("""
        CREATE TABLE IF NOT EXISTS ideas_top_clients (
            id SERIAL PRIMARY KEY,
            timestamp TIMESTAMP,
            client_ip TEXT,
            query_count INTEGER,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)

    # 3. Upstreams
    cur.execute("""
        CREATE TABLE IF NOT EXISTS ideas_upstreams (
            id SERIAL PRIMARY KEY,
            timestamp TIMESTAMP,
            upstream_name TEXT,
            upstream_ip TEXT,
            avg_response_ms NUMERIC,
            query_count INTEGER,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)

    # 4. FTL status
    cur.execute("""
        CREATE TABLE IF NOT EXISTS ideas_ftl_status (
            id SERIAL PRIMARY KEY,
            timestamp TIMESTAMP,
            pid INTEGER,
            system_uptime TEXT,
            cpu_percent NUMERIC,
            memory_percent NUMERIC,
            blocked_domains INTEGER,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)

    # 5. Queries
    cur.execute("""
        CREATE TABLE IF NOT EXISTS ideas_queries (
            id SERIAL PRIMARY KEY,
            timestamp TIMESTAMP,
            domain TEXT,
            query_time TIMESTAMP,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)


# ============================================================
# Insert functions for each topic
# ============================================================
def insert_network_devices(cur, data, ts):
    """Insert network devices data (simplified)."""
    cur.execute(
        """
        INSERT INTO ideas_network_devices (timestamp, total_devices)
        VALUES (%s, %s)
    """,
        (ts, data.get("total_devices", 0)),
    )


def insert_top_clients(cur, data, ts):
    """Insert top clients data (one row per client)."""
    clients = data.get("clients", [])
    for client in clients:
        cur.execute(
            """
            INSERT INTO ideas_top_clients (timestamp, client_ip, query_count)
            VALUES (%s, %s, %s)
        """,
            (ts, client.get("ip"), client.get("count")),
        )


def insert_upstreams(cur, data, ts):
    """Insert upstreams data (one row per upstream)."""
    upstreams = data.get("upstreams", [])
    for u in upstreams:
        cur.execute(
            """
            INSERT INTO ideas_upstreams (timestamp, upstream_name, upstream_ip, avg_response_ms, query_count)
            VALUES (%s, %s, %s, %s, %s)
        """,
            (
                ts,
                u.get("name"),
                u.get("ip"),
                u.get("avg_response", 0),
                u.get("count", 0),
            ),
        )


def insert_ftl_status(cur, data, ts):
    """Insert FTL status data."""
    cur.execute(
        """
        INSERT INTO ideas_ftl_status (timestamp, pid, system_uptime, cpu_percent, memory_percent, blocked_domains)
        VALUES (%s, %s, %s, %s, %s, %s)
    """,
        (
            ts,
            data.get("pid"),
            data.get("system_uptime", "N/A"),
            data.get("cpu_percent", 0),
            data.get("memory_percent", 0),
            data.get("blocked_domains", 0),
        ),
    )


def insert_queries(cur, data, ts):
    """Insert queries data (one row per query)."""
    queries = data.get("queries", [])
    for q in queries:
        cur.execute(
            """
            INSERT INTO ideas_queries (timestamp, domain, query_time)
            VALUES (%s, %s, %s)
        """,
            (
                ts,
                q.get("domain"),
                q.get("time"),  # Já vem formatado como string no produtor
            ),
        )


# ============================================================
# Main consumer loop
# ============================================================


INSERTS = {
    IDEA_TOPICS["network_devices"]: insert_network_devices,
    IDEA_TOPICS["top_clients"]: insert_top_clients,
    IDEA_TOPICS["upstreams"]: insert_upstreams,
    IDEA_TOPICS["ftl_status"]: insert_ftl_status,
    IDEA_TOPICS["queries"]: insert_queries,
}


def handle(cur, data, source):
    ts = datetime.now()
    if SHOW_RECEIVED_MESSAGES:
        print(f"\n📥 Received from {source}:")
        print(f"   Timestamp: {ts}")
        print(f"   Data: {json.dumps(data, indent=2)[:200]}...")
    if cur is not None:
        INSERTS[source](cur, data, ts)


def main():
    consume(
        list(INSERTS),
        "api-ideas-consumer-group",
        config.PIHOLE_DB_API_IDEAS,
        handle,
        TEST_MODE,
        setup=ensure_tables,
    )


if __name__ == "__main__":
    main()
