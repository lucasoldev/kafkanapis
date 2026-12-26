import sys
from datetime import datetime
import re

from config import config
from src.consumers.processing import consume

TEST_MODE = "--test" in sys.argv


def insert_log(cur, data):
    """Insert a log line into the database."""

    # Convert timestamp from "May 14 00:40:02" to "2026-05-14 00:40:02"
    raw_timestamp = data.get("timestamp")
    try:
        # Adiciona o ano atual ao timestamp antes do parse
        current_year = datetime.now().year
        dt = datetime.strptime(f"{current_year} {raw_timestamp}", "%Y %b %d %H:%M:%S")
        timestamp = dt.strftime("%Y-%m-%d %H:%M:%S")
    except (ValueError, TypeError):
        timestamp = None

    cur.execute(
        """
        INSERT INTO dns_logs (timestamp, client_ip, domain, raw, source, timestamp_epoch)
        VALUES (%s, %s, %s, %s, %s, %s)
    """,
        (
            timestamp,
            data.get("client_ip"),
            data.get("domain"),
            data.get("raw"),
            data.get("source"),
            data.get("timestamp_epoch"),
        ),
    )


def parse_log_line(line):
    """Parse a Pi-hole log line and extract timestamp, client_ip, and domain."""
    parts = line.strip().split()
    timestamp = f"{parts[0]} {parts[1]} {parts[2]}"

    # Default values
    client_ip = "unknown"
    domain = "unknown"

    # Pattern 1: "cached" or "cached-stale" - e.g. "cached-stale api.docker.com is 2600:..."
    if "cached" in line:
        if len(parts) > 4:
            domain = parts[4]
            if len(parts) > 6:
                ip = parts[6]
                if re.match(r"^(\d{1,3}\.){3}\d{1,3}$", ip) or ":" in ip:
                    client_ip = ip
        return {
            "timestamp": timestamp,
            "client_ip": client_ip,
            "domain": domain,
            "raw": line.strip(),
        }

    # Pattern 2: "from" - e.g. "query[A] google.com from 192.168.1.50"
    if "from" in line:
        from_index = parts.index("from")
        if from_index > 0 and from_index + 1 < len(parts):
            client_ip = parts[from_index + 1]
            if from_index > 2:
                domain = parts[from_index - 1]
        return {
            "timestamp": timestamp,
            "client_ip": client_ip,
            "domain": domain,
            "raw": line.strip(),
        }

    # Pattern 3: "gravity" - e.g. "gravity blocked sessions.bugsnag.com is 0.0.0.0"
    if "gravity" in line:
        if len(parts) > 3:
            domain = parts[3]
        return {
            "timestamp": timestamp,
            "client_ip": "gravity",
            "domain": domain,
            "raw": line.strip(),
        }

    # Fallback: return raw
    return {
        "timestamp": timestamp,
        "client_ip": "unknown",
        "domain": "unknown",
        "raw": line.strip(),
    }


def parse_and_display(data):
    """Parse and display a log line for debugging (TEST MODE)."""
    raw = data.get("raw", "N/A")
    parsed = parse_log_line(raw)

    print("=" * 60)
    print(f"📄 RAW: {raw}")
    print(f"🕐 Timestamp: {parsed['timestamp']}")
    print(f"💻 Client IP: {parsed['client_ip']}")
    print(f"🌐 Domain: {parsed['domain']}")
    print(f"📦 Source: {data.get('source', 'N/A')}")
    print(f"⏱️ Epoch: {data.get('timestamp_epoch', 'N/A')}")
    print("=" * 60)
    print()  # Simple line break between records


def display_log(data):
    """Display a log line in production mode (cleaner output)."""
    raw = data.get("raw", "N/A")
    parsed = parse_log_line(raw)

    print(
        f"🕐 {parsed['timestamp']} | 💻 {parsed['client_ip']} | 🌐 {parsed['domain']}"
    )
    print()  # Single line break between records


def handle(cur, data, topic):
    if cur is None:
        parse_and_display(data)
        return
    parsed = parse_log_line(data.get("raw", ""))
    data["client_ip"] = parsed["client_ip"]
    data["domain"] = parsed["domain"]
    insert_log(cur, data)
    display_log(data)


def consume_logs():
    consume(
        [config.PIHOLE_LOCAL_LOG_TOPIC],
        "logs-consumer-group",
        config.PIHOLE_DB_LOCAL_LOGS,
        handle,
        TEST_MODE,
        delay=0,
    )


if __name__ == "__main__":
    consume_logs()
