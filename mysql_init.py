import csv
import os
from dotenv import load_dotenv
import mysql.connector


class MySQLInitializer:
    def __init__(self, cards_path, customers_path, transactions_path):
        load_dotenv()
        self.cards_path = cards_path
        self.customers_path = customers_path
        self.transactions_path = transactions_path

        self.conn = mysql.connector.connect(
            host=os.getenv("MYSQL_HOST", "localhost"),
            user=os.getenv("MYSQL_USER", ""),
            password=os.getenv("MYSQL_PASSWORD", ""),
            database=os.getenv("MYSQL_DATABASE", "banking"),
        )
        self.cursor = self.conn.cursor()

    def load_customers(self):
        with open(self.customers_path) as f:
            reader = csv.DictReader(f)
            for row in reader:
                self.cursor.execute(
                    "INSERT INTO customers (customer_id, name, address, credit_score) VALUES (%s, %s, %s, %s)",
                    (
                        row["customer_id"],
                        row["name"],
                        row["address"],
                        row["credit_score"],
                    ),
                )

    def load_cards(self):
        with open(self.cards_path) as f:
            reader = csv.DictReader(f)
            for row in reader:
                self.cursor.execute(
                    "INSERT INTO cards (card_id, customer_id, credit_limit, current_balance) VALUES (%s, %s, %s, %s)",
                    (row["card_id"], row["customer_id"], row["credit_limit"], 0.0),
                )

    def load_transactions(self):
        with open(self.transactions_path) as f:
            reader = csv.DictReader(f)
            for row in reader:
                self.cursor.execute(
                    "INSERT INTO transactions (transaction_id, card_id, merchant_name, timestamp, amount, location, transaction_type, related_transaction_id, status, pending_balance) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)",
                    (
                        row["transaction_id"],
                        row["card_id"],
                        row["merchant_name"],
                        row["timestamp"],
                        row["amount"],
                        row["location"],
                        row["transaction_type"],
                        row["related_transaction_id"],
                        "pending",
                        0.0,
                    ),
                )

    def run(self):
        self.load_customers()
        self.load_cards()
        self.load_transactions()
        self.conn.commit()
        self.cursor.close()
        self.conn.close()


if __name__ == "__main__":
    loader = MySQLInitializer(
        cards_path="dataset_23/cards.csv",
        customers_path="dataset_23/customers.csv",
        transactions_path="dataset_23/transactions.csv",
    )
    loader.run()
