# Comprehensive Concurrency PoC (Industry Standard Edition)

## 📌 The Problem
While using food/grocery delivery apps (like Blinkit, Swiggy, or Zomato), customers sometimes experience receiving an "incoming call waiting" from the exact same masked driver number they are currently connected to.

**Why does this happen?** 
When a driver clicks "call" and the network is spotty, the app might retry the API request. If the backend lacks strict concurrency controls, a **race condition** occurs. Two simultaneous requests hit the telephony API, initiating two independent call bridges to the customer simultaneously.

## 💡 The Solution
This project implements a lightweight **Proof of Concept (PoC)** to demonstrate the problem and solve it using **4 Industry-Standard Strategies**, visualized through a **Streamlit UI**.

1. **Redis Distributed Lock:** Uses `SET NX` to guarantee atomic locking across microservices.
2. **MySQL Unique Constraint:** Relies on relational database integrity errors to drop duplicates.
3. **MySQL Optimistic Locking:** Uses a `version` column to ensure only the first atomic `UPDATE` succeeds.
4. **RabbitMQ Message Queue:** Decouples the API from the telephony logic. A single background consumer pulls messages sequentially, eliminating race conditions entirely.

## 🚀 How to Run the Project

### Prerequisites
1. **Python 3.9+** installed.
2. **Redis Server** and **RabbitMQ Server**. (We recommend using Docker Desktop).
3. **MySQL Server** installed locally.

### Docker Services Setup
Run these two commands in your terminal to spin up the required industry-standard servers:
```bash
# Start Redis
docker run -d --name my-redis -p 6379:6379 redis

# Start RabbitMQ (Includes Web Management UI on port 15672)
docker run -d --name my-rabbitmq -p 5672:5672 -p 15672:15672 rabbitmq:3-management
```

### MySQL Setup
1. Log into your local MySQL server.
2. Run the provided SQL script to create the required tables:
   ```bash
   mysql -u root -p < database_setup.sql
   ```

### Installation
1. Open your terminal in this directory.
2. Create your `.env` file based on `.env.example` and put your MySQL password inside.
3. Install the dependencies:
   ```bash
   pip install -r requirements.txt
   ```

### Running the App
Start the Streamlit UI:
```bash
streamlit run app.py
```

## 🧪 Testing the Race Condition
Select different strategies from the dropdown menu and click "Simulate". Watch the live system logs to see exactly how each technology handles the race condition!
