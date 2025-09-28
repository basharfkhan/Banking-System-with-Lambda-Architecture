import csv
import os
from dotenv import load_dotenv
import mysql.connector


class MySQLUpdater:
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

    def update_cards(self):
        with open(self.cards_path) as f:
            reader = csv.DictReader(f)
            for row in reader:
                self.cursor.execute(
                    "UPDATE cards SET credit_limit = %s, current_balance = %s WHERE card_id = %s",
                    (row["credit_limit"], row["current_balance"], row["card_id"]),
                )

    def update_customers(self):
        with open(self.customers_path) as f:
            reader = csv.DictReader(f)
            for row in reader:
                self.cursor.execute(
                    "UPDATE customers SET credit_score = %s WHERE customer_id = %s",
                    (row["credit_score"], row["customer_id"]),
                )

    def update_transactions(self):
        with open(self.transactions_path) as f:
            reader = csv.DictReader(f)
            for row in reader:
                self.cursor.execute(
                    "UPDATE transactions SET status = %s, pending_balance = %s WHERE transaction_id = %s",
                    (row["status"], row["pending_balance"], row["transaction_id"]),
                )

    def run(self):
        self.update_cards()
        self.update_customers()
        self.update_transactions()
        self.conn.commit()
        self.cursor.close()
        self.conn.close()


if __name__ == "__main__":
    updater = MySQLUpdater(
        cards_path="results/cards_updated.csv",
        customers_path="results/customers_updated.csv",
        transactions_path="results/batch_transactions.csv",
    )
    updater.run()
