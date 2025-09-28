import csv
import os
from collections import defaultdict
from helper import calculate_credit_score_adjustment, calculate_new_credit_limit


class DataProcessor:
    def __init__(self, stream_path, cards_path, customers_path, output_dir):
        self.stream_path = stream_path
        self.cards_path = cards_path
        self.customers_path = customers_path
        self.output_dir = output_dir
        os.makedirs(self.output_dir, exist_ok=True)

        self.cards = {}
        self.customers = {}
        self.user_cards = defaultdict(list)
        self.pending_txns = []

    def _load_cards(self):
        with open(self.cards_path) as f:
            reader = csv.DictReader(f)
            for row in reader:
                row["current_balance"] = 0.0
                self.cards[row["card_id"]] = row
                self.user_cards[row["customer_id"]].append(row)

    def _load_customers(self):
        with open(self.customers_path) as f:
            reader = csv.DictReader(f)
            for row in reader:
                self.customers[row["customer_id"]] = row

    def _load_and_approve_pending(self):
        with open(self.stream_path) as f:
            reader = csv.DictReader(f)
            for row in reader:
                if row["status"] == "pending":
                    row["status"] = "approved"
                    self.pending_txns.append(row)

        with open(
            os.path.join(self.output_dir, "batch_transactions.csv"), "w", newline=""
        ) as f:
            writer = csv.DictWriter(f, fieldnames=self.pending_txns[0].keys())
            writer.writeheader()
            writer.writerows(self.pending_txns)

    def _update_card_balances(self):
        for txn in self.pending_txns:
            card_id = txn["card_id"]
            amount = float(txn["amount"])
            self.cards[card_id]["current_balance"] = self.cards[card_id].get(
                "current_balance", 0.0
            )
            self.cards[card_id]["current_balance"] = str(
                float(self.cards[card_id]["current_balance"]) + amount
            )

    def _update_customer_scores(self):
        for cust_id, cust_row in self.customers.items():
            cust_cards = self.user_cards.get(cust_id, [])
            if not cust_cards:
                continue

            total_balance = sum(float(c["current_balance"]) for c in cust_cards)
            total_limit = sum(float(c["credit_limit"]) for c in cust_cards)
            usage_pct = (total_balance / total_limit) * 100 if total_limit > 0 else 0

            score_delta = calculate_credit_score_adjustment(usage_pct)
            new_score = int(cust_row["credit_score"]) + score_delta
            cust_row["credit_score"] = str(new_score)

            if score_delta < 0:
                for card in cust_cards:
                    old_limit = float(card["credit_limit"])
                    card["credit_limit"] = str(
                        calculate_new_credit_limit(old_limit, score_delta)
                    )

    def _write_outputs(self):
        with open(
            os.path.join(self.output_dir, "cards_updated.csv"), "w", newline=""
        ) as f:
            fieldnames = list(next(iter(self.cards.values())).keys())
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            for card in self.cards.values():
                writer.writerow(card)

        with open(
            os.path.join(self.output_dir, "customers_updated.csv"), "w", newline=""
        ) as f:
            fieldnames = list(next(iter(self.customers.values())).keys())
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            for cust in self.customers.values():
                writer.writerow(cust)

    def run(self):
        self._load_cards()
        self._load_customers()
        self._load_and_approve_pending()
        self._update_card_balances()
        self._update_customer_scores()
        self._write_outputs()


if __name__ == "__main__":
    processor = DataProcessor(
        stream_path="results/stream_transactions.csv",
        cards_path="dataset_23/cards.csv",
        customers_path="dataset_23/customers.csv",
        output_dir="results",
    )
    processor.run()
