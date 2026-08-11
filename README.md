
# Banking System with Lambda Architecture

## 📊 Project Overview

This project simulates a real-time credit card transaction processing system using a **Lambda architecture**. It includes:
- A **Stream Layer** using Kafka for real-time validation of transactions
- A **Batch Layer** for processing and summarizing valid transactions
- A **Serving Layer** that updates and queries the final processed data in MySQL

![Lambda Architecture Model](lambda-architecture.png)

The dataset is sourced from `dataset_23/` and includes:
- `customers.csv`: Customer details with credit scores and addresses
- `cards.csv`: Credit card limits for each user
- `transactions.csv`: Simulated credit card transactions to be processed

---

## 🧰 Required Packages

Install these via pip or your environment manager:

```bash
pip install kafka-python python-dotenv mysql-connector-python
```

You also need a running **Kafka** and **MySQL** server.

---

## 🏗️ Initial MySQL Setup (One-Time Only)

Before running the pipeline, make sure the MySQL database and tables exist.

### 1. Create the `banking` database:

```sql
DROP DATABASE IF EXISTS banking;
CREATE DATABASE banking;
USE banking;
```

### 2. Create the required tables:

```sql
CREATE TABLE customers (
    customer_id VARCHAR(255) PRIMARY KEY,
    name VARCHAR(255),
    address TEXT,
    credit_score INT
);

CREATE TABLE cards (
    card_id VARCHAR(255) PRIMARY KEY,
    customer_id VARCHAR(255),
    credit_limit FLOAT,
    current_balance FLOAT,
    FOREIGN KEY (customer_id) REFERENCES customers(customer_id)
);

CREATE TABLE transactions (
    transaction_id VARCHAR(255) PRIMARY KEY,
    card_id VARCHAR(255),
    merchant_name VARCHAR(255),
    timestamp DATETIME,
    amount FLOAT,
    location VARCHAR(255),
    transaction_type VARCHAR(50),
    related_transaction_id VARCHAR(255),
    status VARCHAR(50),
    pending_balance FLOAT,
    FOREIGN KEY (card_id) REFERENCES cards(card_id)
);
```

You can run these commands in MySQL CLI or any GUI client (e.g., MySQL Workbench).

---

## 🚀 How to Run the Code

All scripts are split into separate layers:

### 1. Load Initial Data into MySQL (Serving Layer Init)

```bash
python mysql_init.py
```

- Loads `customers.csv`, `cards.csv`, and `transactions.csv` into MySQL database `banking`.

---

### 2. Run Kafka Consumer (Stream Layer) (Assuming Zookeeper and Kafka Server are already running)

```bash
python consumer.py
```

- Processes real-time transactions.
- Outputs stream results to: `results/stream_transactions.csv`

---

### 3. Run Kafka Producer (Stream Layer) (Assuming Zookeeper and Kafka Server are already running)

```bash
python producer.py
```

- Reads transactions from MySQL and pushes them into Kafka topic `user-data`.

---

### 4. Run Batch Processing (Batch Layer)

```bash
python data_processor.py
```

- Reads from `stream_transactions.csv`
- Approves valid transactions and generates:
  - `results/batch_transactions.csv`
  - `results/cards_updated.csv`
  - `results/customers_updated.csv`

---

### 5. Update Final Results Back into MySQL (Serving Layer Final)

```bash
python mysql_serving.py
```

- Updates MySQL records with final approved transaction statuses, balances, and credit scores.

---

## ✅ Code Design & Structure

- All logic is implemented using **Python classes and member functions**.
- All files formatted with `black` for readability and compliance.
- Environment variables are stored in a `.env` file.
- A `.env.example` file is provided to simplify setup.

---

## 📄 Files

- `mysql_init.py`: Load CSV data into MySQL
- `producer.py`: Kafka producer streaming transactions
- `consumer.py`: Kafka consumer processing and validating transactions
- `data_processor.py`: Batch processing and aggregation
- `mysql_serving.py`: Update database with final results
- `.env.example`: Template for environment configuration

---

## 📝 Notes

Make sure your MySQL and Kafka services are running before executing the scripts.

## Copyright
This project is copyrighted by **Zimeng Lyu** and cannot be used for teaching purposes.

