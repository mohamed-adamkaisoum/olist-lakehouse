"""Generate deterministic Olist fixtures with the standard library."""
import csv
import random
from datetime import datetime, timedelta
from paths import DATA

SOURCE = DATA / "source"
HEADERS = {
    "orders": "order_id customer_id order_status order_purchase_timestamp order_approved_at order_delivered_carrier_date order_delivered_customer_date order_estimated_delivery_date",
    "order_items": "order_id order_item_id product_id seller_id shipping_limit_date price freight_value",
    "customers": "customer_id customer_unique_id customer_zip_code_prefix customer_city customer_state",
    "products": "product_id product_category_name product_name_lenght product_description_lenght product_photos_qty product_weight_g product_length_cm product_height_cm product_width_cm",
}


def generate():
    rng = random.Random(42)
    uid = lambda: f"{rng.getrandbits(128):032x}"
    tables = {name: [] for name in HEADERS}
    for i in range(60):
        tables["products"].append([uid(), ["beleza_saude", "moveis_decoracao", "esporte_lazer"][i % 3],
                                   36, 410, 2, rng.randint(100, 5000), 30, 12, 22])
    sellers = [uid() for _ in range(12)]
    for month in range(1, 5):
        for _ in range(300):
            oid, cid = uid(), uid()
            state, city, zip_code, base = rng.choice([
                ("SP", "sao paulo", "01310", 4), ("RJ", "rio de janeiro", "20010", 7),
                ("AM", "manaus", "69005", 12)])
            tables["customers"].append([cid, uid(), zip_code, city, state])
            date = datetime(2018, month, rng.randint(1, 28), rng.randrange(24))
            eta = date.replace(hour=0) + timedelta(days=base + rng.randint(2, 9))
            actual = date + timedelta(days=base + rng.randint(-1, 6))
            canceled = rng.random() < .04
            tables["orders"].append([oid, cid, "canceled" if canceled else "delivered", date,
                                     date + timedelta(hours=1), "" if canceled else date + timedelta(days=2),
                                     "" if canceled else actual, eta])
            for line in range(1, rng.choice([2, 2, 2, 3, 4])):
                product = rng.choice(tables["products"])
                tables["order_items"].append([oid, line, product[0], rng.choice(sellers),
                                              date + timedelta(days=3), round(20 + product[5]/20, 2),
                                              round(base * 2 + rng.random()*5, 2)])
    return tables


if __name__ == "__main__":
    SOURCE.mkdir(parents=True, exist_ok=True)
    if any(SOURCE.glob("olist_*_dataset.csv")):
        raise SystemExit("Existing sources preserved. Run scripts/simulate_stream.py.")
    for name, rows in generate().items():
        with (SOURCE / f"olist_{name}_dataset.csv").open("x", encoding="utf-8", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(HEADERS[name].split())
            writer.writerows(rows)
        print(name, len(rows))
