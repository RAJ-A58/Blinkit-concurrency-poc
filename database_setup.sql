CREATE DATABASE IF NOT EXISTS blinkit_poc;
USE blinkit_poc;

-- Table for Unique Constraint Strategy
CREATE TABLE IF NOT EXISTS active_calls (
    order_id VARCHAR(50) PRIMARY KEY,
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- Table for Optimistic Locking Strategy
CREATE TABLE IF NOT EXISTS orders (
    order_id VARCHAR(50) PRIMARY KEY,
    status VARCHAR(50) DEFAULT 'pending',
    version INT DEFAULT 1
);
