import sys
import json
import psycopg2
from datetime import datetime
from uuid import UUID
from confluent_kafka import Consumer, KafkaException
from src.faker_topics import PACKAGES, TOPICS
from config import config

# ============================================================
# TEST MODE
# ============================================================
TEST_MODE = "--test" in sys.argv
if TEST_MODE:
    print("🧪 Running in TEST MODE - no data will be inserted into the database")
    print("=" * 60)

# ============================================================
# DISPLAY OPTION
# ============================================================
SHOW_RECEIVED_MESSAGES = True  # Set to False to disable

# ============================================================
# PostgreSQL settings (Faker database)
# ============================================================
PG_HOST = 'localhost'
PG_PORT = config.POSTGRES_PORT
PG_DB = config.FAKER_DB
PG_USER = config.POSTGRES_USER
PG_PASSWORD = config.POSTGRES_PASSWORD

def connect_db():
    """Connect to PostgreSQL and return the connection."""
    if TEST_MODE:
        return None
    conn = psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        dbname=PG_DB,
        user=PG_USER,
        connect_timeout=5,
        password=PG_PASSWORD
    )
    return conn

def ensure_tables(conn):
    """Create tables for each Faker package if they don't exist."""
    cur = conn.cursor()
    
    cur.execute("""
        CREATE TABLE IF NOT EXISTS faker_processed_events (
            event_key TEXT PRIMARY KEY
        )
    """)

    # Faker tables for each package
    cur.execute("""
        CREATE TABLE IF NOT EXISTS faker_person (
            id SERIAL PRIMARY KEY,
            timestamp TIMESTAMP,
            name TEXT,
            first_name TEXT,
            last_name TEXT,
            email TEXT,
            phone TEXT,
            cellphone TEXT,
            cpf TEXT,
            rg TEXT,
            job TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)
    
    cur.execute("""
        CREATE TABLE IF NOT EXISTS faker_address (
            id SERIAL PRIMARY KEY,
            timestamp TIMESTAMP,
            street TEXT,
            number TEXT,
            city TEXT,
            state TEXT,
            state_abbr TEXT,
            zipcode TEXT,
            country TEXT,
            full_address TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)
    
    cur.execute("""
        CREATE TABLE IF NOT EXISTS faker_internet (
            id SERIAL PRIMARY KEY,
            timestamp TIMESTAMP,
            url TEXT,
            domain TEXT,
            ipv4 TEXT,
            ipv6 TEXT,
            mac TEXT,
            user_agent TEXT,
            slug TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)
    
    cur.execute("""
        CREATE TABLE IF NOT EXISTS faker_text (
            id SERIAL PRIMARY KEY,
            timestamp TIMESTAMP,
            sentence TEXT,
            paragraph TEXT,
            text TEXT,
            word TEXT,
            words TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)
    
    cur.execute("""
        CREATE TABLE IF NOT EXISTS faker_numbers (
            id SERIAL PRIMARY KEY,
            timestamp TIMESTAMP,
            random_int INTEGER,
            random_digit INTEGER,
            random_number INTEGER,
            pyint INTEGER,
            pystr TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)
    
    cur.execute("""
        CREATE TABLE IF NOT EXISTS faker_dates (
            id SERIAL PRIMARY KEY,
            timestamp TIMESTAMP,
            date TEXT,
            datetime TEXT,
            time TEXT,
            date_this_year TEXT,
            date_this_month TEXT,
            future_date TEXT,
            past_date TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)
    
    cur.execute("""
        CREATE TABLE IF NOT EXISTS faker_credit (
            id SERIAL PRIMARY KEY,
            timestamp TIMESTAMP,
            card_number TEXT,
            card_provider TEXT,
            card_security_code TEXT,
            iban TEXT,
            bic TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)
    
    cur.execute("""
        CREATE TABLE IF NOT EXISTS faker_company (
            id SERIAL PRIMARY KEY,
            timestamp TIMESTAMP,
            name TEXT,
            suffix TEXT,
            catch_phrase TEXT,
            industry TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)
    
    cur.execute("""
        CREATE TABLE IF NOT EXISTS faker_misc (
            id SERIAL PRIMARY KEY,
            timestamp TIMESTAMP,
            color TEXT,
            hex_color TEXT,
            uuid TEXT,
            file_extension TEXT,
            mime_type TEXT,
            emoji TEXT,
            password TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)
    
    cur.execute("""
        CREATE TABLE IF NOT EXISTS faker_geo (
            id SERIAL PRIMARY KEY,
            timestamp TIMESTAMP,
            latitude NUMERIC,
            longitude NUMERIC,
            coordinate TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    """)
    
    conn.commit()
    cur.close()

# SQL identifiers stay fixed even when the topic configuration changes.
PACKAGE_COLUMNS = {
    PACKAGES["person"]["topic"]: ("faker_person", ['name', 'first_name', 'last_name', 'email', 'phone', 'cellphone', 'cpf', 'rg', 'job']),
    PACKAGES["address"]["topic"]: ("faker_address", ['street', 'number', 'city', 'state', 'state_abbr', 'zipcode', 'country', 'full_address']),
    PACKAGES["internet"]["topic"]: ("faker_internet", ['url', 'domain', 'ipv4', 'ipv6', 'mac', 'user_agent', 'slug']),
    PACKAGES["text"]["topic"]: ("faker_text", ['sentence', 'paragraph', 'text', 'word', 'words']),
    PACKAGES["numbers"]["topic"]: ("faker_numbers", ['random_int', 'random_digit', 'random_number', 'pyint', 'pystr']),
    PACKAGES["dates"]["topic"]: ("faker_dates", ['date', 'datetime', 'time', 'date_this_year', 'date_this_month', 'future_date', 'past_date']),
    PACKAGES["credit"]["topic"]: ("faker_credit", ['card_number', 'card_provider', 'card_security_code', 'iban', 'bic']),
    PACKAGES["company"]["topic"]: ("faker_company", ['name', 'suffix', 'catch_phrase', 'industry']),
    PACKAGES["misc"]["topic"]: ("faker_misc", ['color', 'hex_color', 'uuid', 'file_extension', 'mime_type', 'emoji', 'password']),
    PACKAGES["geo"]["topic"]: ("faker_geo", ['latitude', 'longitude', 'coordinate']),
}

# SQL column to event key, scoped by table because "name" has two meanings.
EVENT_KEYS = {
    "faker_person": {"phone": "phone_number", "cellphone": "cellphone_number"},
    "faker_address": {
        "street": "street_name", "number": "building_number",
        "zipcode": "postcode", "full_address": "address",
    },
    "faker_internet": {"domain": "domain_name", "mac": "mac_address"},
    "faker_dates": {"datetime": "date_time"},
    "faker_credit": {
        "card_number": "credit_card_number", "card_provider": "credit_card_provider",
        "card_security_code": "credit_card_security_code", "bic": "swift",
    },
    "faker_company": {"name": "company", "suffix": "company_suffix", "industry": "job"},
    "faker_misc": {"color": "color_name", "uuid": "uuid4"},
}


def event_key(data, msg):
    """Only legacy messages without an ID use their Kafka position."""
    if "event_id" not in data:
        return f"kafka:{msg.topic()}:{msg.partition()}:{msg.offset()}"

    value = data["event_id"]
    if not isinstance(value, str):
        raise ValueError("event_id must be a UUID string")
    return f"uuid:{UUID(value)}"


def insert_data(conn, data, table_name, fields, key):
    """Commit the event key and its business row in one transaction."""
    cur = conn.cursor()
    try:
        cur.execute("""
            INSERT INTO faker_processed_events (event_key) VALUES (%s)
            ON CONFLICT (event_key) DO NOTHING
            RETURNING event_key
        """, (key,))
        is_new = cur.fetchone() is not None
        if is_new:
            placeholders = ", ".join(["%s"] * len(fields))
            columns = ", ".join(fields)
            keys = EVENT_KEYS.get(table_name, {})
            values = [data.get(keys.get(field, field), data.get(field)) for field in fields]
            query = f"INSERT INTO {table_name} (timestamp, {columns}) VALUES (%s, {placeholders})"
            cur.execute(query, [datetime.now()] + values)
        conn.commit()
        return is_new
    except (Exception, KeyboardInterrupt):
        conn.rollback()
        raise
    finally:
        cur.close()


# ============================================================
# Main consumer loop
# ============================================================
def main():
    conf = {
        "bootstrap.servers": config.KAFKA_BOOTSTRAP,
        "group.id": "faker-preview" if TEST_MODE else "faker-consumer-group",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "allow.auto.create.topics": False,
    }
    consumer = Consumer(conf)
    conn = None
    try:
        if not TEST_MODE:
            conn = connect_db()
            ensure_tables(conn)
        consumer.subscribe(TOPICS)
        print(f"Listening to topics: {TOPICS}")
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                raise KafkaException(msg.error())

            data = json.loads(msg.value())
            if SHOW_RECEIVED_MESSAGES:
                print(
                    f"Received from {msg.topic()} [{msg.partition()}] at offset {msg.offset()}"
                )
                print(json.dumps(data, indent=2)[:200])
            if TEST_MODE:
                continue

            table, fields = PACKAGE_COLUMNS[msg.topic()]
            key = event_key(data, msg)
            if not insert_data(conn, data, table, fields, key):
                print(f"Already processed: {key}")
            # Kafka stores the next offset. Never advance past a failed SQL write.
            for partition in consumer.commit(message=msg, asynchronous=False):
                if partition.error:
                    raise KafkaException(partition.error)
    except KeyboardInterrupt:
        print("Consumer interrupted.")
    finally:
        try:
            if conn is not None:
                conn.close()
        finally:
            consumer.close()
        print("Consumer closed.")


if __name__ == "__main__":
    main()
