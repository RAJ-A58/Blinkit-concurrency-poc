# Comprehensive Concurrency PoC (Industry Standard Edition)

![Architecture Diagram](Architecture_diagram.png)

## The Problem
While using food/grocery delivery apps (like Blinkit, Swiggy, or Zomato), customers sometimes experience receiving an "incoming call waiting" from the exact same masked driver number they are currently connected to.

**Why does this happen?** 
When a driver clicks "call" and the network is spotty, the app might retry the API request. If the backend lacks strict concurrency controls, a **race condition** occurs. Two simultaneous requests hit the telephony API, initiating two independent call bridges to the customer simultaneously.

## The Solution
This project implements a lightweight **Proof of Concept (PoC)** to demonstrate the problem and solve it using **4 Industry-Standard Strategies**, visualized through a **Streamlit UI**.

1. **Redis Distributed Lock:** Uses `SET NX` to guarantee atomic locking across microservices.
2. **MySQL Unique Constraint:** Relies on relational database integrity errors to drop duplicates.
3. **MySQL Optimistic Locking:** Uses a `version` column to ensure only the first atomic `UPDATE` succeeds.
4. **RabbitMQ Message Queue:** Decouples the API from the telephony logic. A single background consumer pulls messages sequentially, eliminating race conditions entirely.

## How to Run the Project (Production DevOps Edition)

This project has been fully containerized into a single deployment using Docker Compose. 

### Prerequisites
1. **Docker Desktop** installed and running on your machine.

### One-Click Deployment
Open your terminal in this directory and run the ultimate DevOps flex:
```bash
docker-compose up --build
```

That's it! Docker will automatically:
- Download and boot a **Redis** container.
- Download and boot a **RabbitMQ** management container.
- Boot a **MySQL 8.0** container and auto-initialize the database schema from `database_setup.sql`.
- Build the **Python 3.9** image and launch the Streamlit frontend.

The UI will be available at `http://localhost:8501`.

## Testing the Race Condition
Select different strategies from the dropdown menu and click "Simulate". Watch the live system logs to see exactly how each technology handles the race condition!
