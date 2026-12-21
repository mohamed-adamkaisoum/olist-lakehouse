"""Publish complete monthly Olist batches atomically."""
import argparse
import csv
import logging
import tempfile
import time
from collections import defaultdict
from datetime import datetime
from pathlib import Path

from paths import DATA


def read(name):
    with (DATA / "source" / f"olist_{name}_dataset.csv").open(encoding="utf-8-sig", newline="") as f:
        yield from csv.DictReader(f)


def write(folder, name, rows):
    with (DATA / "source" / f"olist_{name}_dataset.csv").open(encoding="utf-8-sig", newline="") as src:
        header = next(csv.reader(src))
    with (folder / f"{name}.csv").open("w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=header)
        writer.writeheader()
        writer.writerows(rows)


def publish(month, orders, historical=False):
    ids = {o["order_id"] for o in orders}
    clients = {o["customer_id"] for o in orders}
    items = [i for i in read("order_items") if i["order_id"] in ids]
    products = {i["product_id"] for i in items}
    with tempfile.TemporaryDirectory(dir=DATA) as tmp:
        folder = Path(tmp) / month
        folder.mkdir()
        write(folder, "orders", orders)
        write(folder, "order_items", items)
        write(folder, "customers", [c for c in read("customers") if c["customer_id"] in clients])
        write(folder, "products", [p for p in read("products") if p["product_id"] in products])
        if historical:
            (folder / "_history").touch()
        folder.rename(DATA / "raw" / month)
    logging.info("%s published, %d orders, %d rows", month, len(ids), len(items))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--backfill-through", metavar="YYYY-MM", help="initial inclusive backfill")
    parser.add_argument("--interval", type=float, help="seconds between months, zero to publish all")
    args = parser.parse_args()
    if args.interval is not None and args.interval < 0:
        parser.error("Negative interval")
    for name in ("raw", "archive"):
        (DATA / name).mkdir(parents=True, exist_ok=True)
    months = defaultdict(list)
    for row in read("orders"):
        month = datetime.fromisoformat(row["order_purchase_timestamp"]).strftime("%Y-%m")
        months[month].append(row)
    batches = [p for d in ("raw", "archive") for p in (DATA / d).glob("????-??")]
    cutoff = max((p.name for p in batches if (p / "_history").exists()), default="")
    if args.backfill_through:
        end = args.backfill_through
        if batches or (DATA / "lakehouse").exists() or end not in months or args.interval is not None:
            parser.error("Backfill needs an empty lake, an existing month and no --interval")
        publish(end, [row for m in sorted(months) if m <= end for row in months[m]], historical=True)
        return
    sent = False
    for month in sorted(months):
        if month <= cutoff:
            continue
        if any((DATA / d / month).exists() for d in ("raw", "archive")):
            continue
        if sent:
            time.sleep(args.interval)
        publish(month, months[month])
        sent = True
        if args.interval is None:
            return
    logging.info("No remaining months")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
