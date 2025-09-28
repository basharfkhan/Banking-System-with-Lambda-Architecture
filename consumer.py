import json
import os
import re
import time
import datetime
from kafka import KafkaConsumer
from collections import defaultdict
from dotenv import load_dotenv
import mysql.connector
from helper import is_location_close_enough


class Consumer:
    def __init__(self, output_path):
        load_dotenv()
        self.output_path = output_path

        self.card_limits = {}
        self.card_balances = defaultdict(float)
        self.customer_zip = {}
        self.output = []

        self._load_metadata_from_mysql()

    def _load_metadata_from_mysql(self):
        conn = mysql.connector.connect(
            host=os.getenv("MYSQL_HOST", "localhost"),
            user=os.getenv("MYSQL_USER", ""),
            password=os.getenv("MYSQL_PASSWORD", ""),
            database=os.getenv("MYSQL_DATABASE", "banking"),
        )
        cursor = conn.cursor(dictionary=True)

        # Map customer_id -> zip from customers
        cursor.execute("SELECT customer_id, address FROM customers")
        customer_zips = {}
        for row in cursor.fetchall():
            match = re.search(r"\b\d{5}\b", row["address"])
            customer_zips[row["customer_id"]] = match.group() if match else ""

        # Load card limits and associate zip codes
        cursor.execute("SELECT card_id, customer_id, credit_limit FROM cards")
        for row in cursor.fetchall():
            self.card_limits[row["card_id"]] = float(row["credit_limit"])
            self.customer_zip[row["card_id"]] = customer_zips.get(
                row["customer_id"], ""
            )

        cursor.close()
        conn.close()

    def process(self):
        consumer = KafkaConsumer(
            "user-data",
            bootstrap_servers="localhost:9092",
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        )

        for msg in consumer:
            txn = msg.value
            self._process_transaction(txn)
            self._write_csv()

    def _process_transaction(self, txn):
        card_id = txn["card_id"]
        amount = float(txn["amount"])
        merchant_zip = txn["location"][:5]
        card_limit = self.card_limits.get(card_id, 0)
        pending_balance = self.card_balances[card_id]
        customer_zipcode = self.customer_zip.get(card_id, "")

        decline_reason = None

        if abs(amount) >= 0.5 * card_limit:
            decline_reason = "Amount ≥ 50% of limit"
        elif not is_location_close_enough(customer_zipcode, merchant_zip):
            decline_reason = "Location too far"
        elif amount > 0 and (pending_balance + amount) > card_limit:
            decline_reason = "Exceeds credit limit"

        if decline_reason:
            txn["status"] = "declined"
            print(f"DECLINED: {txn['transaction_id']} – {decline_reason}")
        else:
            if txn["transaction_type"] in ["refund", "cancel"]:
                self.card_balances[card_id] -= abs(amount)
            else:
                self.card_balances[card_id] += amount
            txn["status"] = "pending"

        txn["pending_balance"] = round(self.card_balances[card_id], 2)

        # Format timestamp to 'M/D/YY H:MM'
        if "timestamp" in txn:
            try:
                parsed_time = datetime.datetime.fromisoformat(str(txn["timestamp"]))
                txn["timestamp"] = (
                    parsed_time.strftime("%-m/%-d/%y %-H:%M")
                    if os.name != "nt"
                    else parsed_time.strftime("%#m/%#d/%y %#H:%M")
                )
            except Exception:
                pass

        self.output.append(txn)

    def _write_csv(self):
        import csv

        os.makedirs(os.path.dirname(self.output_path), exist_ok=True)
        field_order = [
            "transaction_id",
            "card_id",
            "merchant_name",
            "timestamp",
            "amount",
            "location",
            "transaction_type",
            "related_transaction_id",
            "status",
            "pending_balance",
        ]
        filtered_output = [
            {key: txn.get(key, "") for key in field_order} for txn in self.output
        ]
        with open(self.output_path, "w", newline="") as f:
            writer = csv.DictWriter(f, fieldnames=field_order)
            writer.writeheader()
            writer.writerows(filtered_output)


if __name__ == "__main__":
    Consumer(output_path="results/stream_transactions.csv").process()
