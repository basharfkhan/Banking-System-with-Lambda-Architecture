import json
import time
import os
import datetime
import mysql.connector
from dotenv import load_dotenv
from kafka import KafkaProducer


class Producer:
    def __init__(self, topic="user-data", bootstrap_servers="localhost:9092"):
        load_dotenv()
        self.topic = topic
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )
        self.conn = mysql.connector.connect(
            host=os.getenv("MYSQL_HOST", "localhost"),
            user=os.getenv("MYSQL_USER", ""),
            password=os.getenv("MYSQL_PASSWORD", ""),
            database=os.getenv("MYSQL_DATABASE", "banking"),
        )
        self.cursor = self.conn.cursor(dictionary=True)

    def stream_from_mysql(self, delay=0.1):
        self.cursor.execute("SELECT * FROM transactions ORDER BY timestamp ASC")
        for row in self.cursor.fetchall():
            # Convert any datetime values to ISO format strings for JSON serialization
            for key, value in row.items():
                if isinstance(value, (datetime.datetime, datetime.date)):
                    row[key] = value.isoformat()

            self.producer.send(self.topic, row)
            print(f"Sent: {row}")
            time.sleep(delay)

        self.producer.flush()


if __name__ == "__main__":
    Producer().stream_from_mysql()
