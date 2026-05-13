CREATE DATABASE oltp;

\c oltp;

CREATE TABLE users (
    id SERIAL PRIMARY KEY,
    name VARCHAR(100),
    email VARCHAR(100),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

ALTER TABLE users REPLICA IDENTITY FULL;

INSERT INTO users (name, email) VALUES
('Alice', 'alice@example.com'),
('Bob', 'bob@example.com'),
('Charlie', 'charlie@example.com');

CREATE TABLE trino_audit_log (
    id SERIAL PRIMARY KEY,
    query_id VARCHAR(100),
    trino_user VARCHAR(100),
    query_text TEXT,
    execution_time_ms BIGINT,
    recorded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

