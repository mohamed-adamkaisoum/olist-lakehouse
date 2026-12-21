"""Check archived batches from the project root."""
import csv
import io
import subprocess
from collections import Counter, defaultdict
from decimal import Decimal
from paths import DATA


def read(path):
    with path.open(encoding="utf-8", newline="") as f:
        yield from csv.DictReader(f)


def exported(name):
    rows = list(read(DATA / "gold_exports" / f"{name}.csv"))
    output = subprocess.check_output(["docker", "compose", "exec", "-T", "db", "psql",
                                      "-U", "olist", "-d", "olist", "-c",
                                      f"COPY gold.{name} TO STDOUT WITH CSV HEADER"])
    db = csv.DictReader(io.StringIO(output.decode("utf-8")))
    assert Counter(tuple(r.items()) for r in rows) == Counter(tuple(r.items()) for r in db), name
    print(f"{name} : CSV = SQL ({len(rows)} rows)")
    return rows


def check():
    months = defaultdict(list)
    revenue = Decimal(0)
    eligible = set()
    batches = sorted((DATA / "archive").glob("????-??"))
    assert batches, "Wait for archival to finish"
    for folder in batches:
        delivered = set()
        for row in {r["order_id"]: r for r in read(folder / "orders.csv")}.values():
            if row["order_status"] not in ("canceled", "unavailable"):
                eligible.add(row["order_id"])
            if row["order_status"] != "delivered":
                continue
            delivered.add(row["order_id"])
            actual = row["order_delivered_customer_date"][:10]
            eta = row["order_estimated_delivery_date"][:10]
            purchase = row["order_purchase_timestamp"][:10]
            if actual >= purchase and eta >= purchase:
                months[purchase[:7]].append(actual > eta)
        items = {(r["order_id"], r["order_item_id"]): r for r in read(folder / "order_items.csv")}
        revenue += sum(Decimal(r["price"]) for r in items.values() if r["order_id"] in delivered)
    sales = exported("revenue_by_state_category")
    assert sum(Decimal(r["revenue_brl"]) for r in sales) == revenue
    late = exported("monthly_lateness")
    assert len(late) == len(months)
    for r in late:
        values = months[r["purchase_month"]]
        assert len(values) == int(r["orders_count"]) and sum(values) == int(r["late_count"])
        assert abs(sum(values) / len(values) - float(r["late_rate"])) < 1e-10
    predictions = exported("ml_late_predictions")
    assert len(predictions) == len(eligible) and {r["order_id"] for r in predictions} == eligible
    for r in predictions:
        if r["split"] != "unscored":
            assert 0 <= float(r["late_probability"]) <= 1
    metric, = exported("ml_metrics")
    assert metric["batch_id"] == batches[-1].name
    if metric["brier_score"]:
        test = [r for r in predictions if r["split"] == "test"]
        assert len(test) == int(metric["test_count"])
        mse = sum((int(r["is_late"]) - float(r["late_probability"]))**2 for r in test) / len(test)
        assert abs(mse - float(metric["brier_score"])) < 1e-10
    print(f"OK : {len(batches)} batches, revenue {revenue} BRL, metrics {metric}")


if __name__ == "__main__":
    check()
