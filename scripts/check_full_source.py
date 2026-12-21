"""Verify the complete source after all batches are archived."""
from collections import Counter, defaultdict
from decimal import Decimal
from itertools import groupby

from check_results import DATA, check, read


def source(table):
    return read(DATA / "source" / f"olist_{table}_dataset.csv")


def verify_sources():
    batches = sorted((DATA / "archive").glob("????-??"))
    for table in ("orders", "order_items", "customers", "products"):
        expected = Counter(tuple(r.values()) for r in source(table))
        actual = Counter(tuple(r.values()) for b in batches for r in read(b / f"{table}.csv"))
        if table == "products":
            # Products may occur in several batches.
            actual = Counter(actual.keys())
        assert expected == actual, f"{table} : incomplete or mismatched archive"
        print(table, len(expected))


def verify_sales():
    states = {r["customer_id"]: r["customer_state"] for r in source("customers")}
    orders = {r["order_id"]: states[r["customer_id"]] for r in source("orders")
              if r["order_status"] == "delivered"}
    categories = {r["product_id"]: r["product_category_name"] or "inconnue" for r in source("products")}
    revenue, freight = defaultdict(Decimal), defaultdict(Decimal)
    for item in source("order_items"):
        if item["order_id"] in orders:
            key = orders[item["order_id"]], categories[item["product_id"]]
            revenue[key] += Decimal(item["price"])
            freight[key] += Decimal(item["freight_value"])
    rows = list(read(DATA / "gold_exports/revenue_by_state_category.csv"))
    assert len(rows) == len(revenue)
    for row in rows:
        key = row["customer_state"], row["product_category_name"]
        price, fee = revenue.pop(key), freight.pop(key)
        assert (price, fee, price + fee) == tuple(Decimal(row[k]) for k in
                                                   ("revenue_brl", "freight_brl", "total_brl"))
    print("Verified sales for", len(rows), "groups")


def verify_model():
    labels = {}
    for r in source("orders"):
        if r["order_status"] in ("canceled", "unavailable"):
            continue
        day = r["order_purchase_timestamp"][:10]
        arrival, eta = r["order_delivered_customer_date"][:10], r["order_estimated_delivery_date"][:10]
        valid = r["order_status"] == "delivered" and min(arrival, eta) >= day
        labels[r["order_id"]] = (r["order_purchase_timestamp"], str(int(arrival > eta)) if valid else "")
    ordered = sorted((date, oid) for oid, (date, label) in labels.items() if label)
    training = {oid for _, oid in ordered[:int(.8 * len(ordered))]}
    test = []
    for r in read(DATA / "gold_exports/ml_late_predictions.csv"):
        oid = r["order_id"]
        label = labels[oid][1]
        assert label == r["is_late"]
        assert r["split"] == ("train" if oid in training else "test" if label else "pending")
        if r["split"] == "test":
            test.append((float(r["late_probability"]), int(label)))
    # Count ordered positive-negative pairs, assigning half credit for ties.
    wins = positives = negatives = 0
    for _, group in groupby(sorted(test), key=lambda pair: pair[0]):
        counts = Counter(label for _, label in group)
        wins += counts[1] * (negatives + counts[0] / 2)
        positives += counts[1]
        negatives += counts[0]
    auc = wins / (positives * negatives)
    metric, = read(DATA / "gold_exports/ml_metrics.csv")
    assert abs(auc - float(metric["roc_auc"])) < 1e-10
    assert int(metric["train_count"]) == len(training)
    prior = sum(int(labels[oid][1]) for oid in training) / len(training)
    baseline = sum((y - prior) ** 2 for _, y in test) / len(test)
    print("Training rate", prior, "test rate", positives / len(test), "Brier constant", baseline)
    print("AUC", auc, "test positives", positives, "negatives", negatives,
          "unlabeled", len(labels) - len(ordered))


if __name__ == "__main__":
    if not __debug__:
        raise SystemExit("Relancer sans l'option -O pour conserver les assertions.")
    verify_sources()
    verify_sales()
    verify_model()
    check()
