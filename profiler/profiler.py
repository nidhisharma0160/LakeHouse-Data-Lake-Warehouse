import os
import time
import logging
from trino.dbapi import connect as trino_connect
import psycopg2
from psycopg2.extras import execute_values

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

TRINO_HOST = os.getenv("TRINO_HOST", "trino")
TRINO_PORT = os.getenv("TRINO_PORT", "8080")
TRINO_USER = os.getenv("TRINO_USER", "admin")

PG_HOST = os.getenv("POSTGRES_HOST", "postgres-oltp")
PG_PORT = os.getenv("POSTGRES_PORT", "5432")
PG_USER = os.getenv("POSTGRES_USER", "postgres")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD", "password")
PG_DB = os.getenv("POSTGRES_DB", "oltp")

POLL_INTERVAL = 10  # seconds
SLOW_QUERY_THRESHOLD_MS = 3000

def get_pg_connection():
    return psycopg2.connect(
        host=PG_HOST,
        port=PG_PORT,
        user=PG_USER,
        password=PG_PASSWORD,
        database=PG_DB
    )

def get_trino_connection():
    return trino_connect(
        host=TRINO_HOST,
        port=TRINO_PORT,
        user=TRINO_USER,
        catalog="system"
    )

def run_profiler():
    logging.info("Starting Trino Slow Query Profiler...")
    
    # Keep track of query IDs we've already logged to avoid duplicates
    seen_queries = set()
    
    while True:
        try:
            trino_conn = get_trino_connection()
            cur = trino_conn.cursor()
            
            # Query system.runtime.queries for completed queries taking > 3s
            cur.execute(f"""
                SELECT query_id, user, query, to_milliseconds(execution_time) as exec_ms
                FROM system.runtime.queries
                WHERE state = 'FINISHED'
                  AND to_milliseconds(execution_time) > {SLOW_QUERY_THRESHOLD_MS}
            """)
            
            slow_queries = cur.fetchall()
            
            new_queries = []
            for row in slow_queries:
                q_id, user, text, exec_ms = row
                if q_id not in seen_queries:
                    # Ignore the profiler's own queries
                    if "system.runtime.queries" not in text:
                        new_queries.append((q_id, user, text, exec_ms))
                    seen_queries.add(q_id)
            
            # Prune seen set occasionally (keep latest 1000)
            if len(seen_queries) > 1000:
                seen_queries = set(list(seen_queries)[-500:])
            
            if new_queries:
                logging.info(f"Found {len(new_queries)} new slow queries. Logging to Postgres...")
                pg_conn = get_pg_connection()
                pg_cur = pg_conn.cursor()
                execute_values(
                    pg_cur,
                    "INSERT INTO trino_audit_log (query_id, trino_user, query_text, execution_time_ms) VALUES %s",
                    new_queries
                )
                pg_conn.commit()
                pg_cur.close()
                pg_conn.close()
                
        except Exception as e:
            logging.error(f"Error profiling Trino queries: {e}")
            
        time.sleep(POLL_INTERVAL)

if __name__ == "__main__":
    # Wait a bit for services to start
    time.sleep(15)
    run_profiler()
