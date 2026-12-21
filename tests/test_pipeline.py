"""Exercise the public CLI against private, temporary datasets."""
import csv
import os
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPTS = Path(__file__).resolve().parents[1] / "scripts"


def run(root, *args, generator=False, success=True):
    script = "setup_sample_data.py" if generator else "simulate_stream.py"
    result = subprocess.run([sys.executable, SCRIPTS / script, *args], capture_output=True,
                            env={**os.environ, "OLIST_DATA_DIR": str(root)})
    assert (result.returncode == 0) == success, result.stderr


@pytest.fixture
def lake(tmp_path):
    run(tmp_path, generator=True)
    return tmp_path


def read(path):
    with path.open(encoding="utf-8", newline="") as f:
        return list(csv.DictReader(f))


def test_protect_existing_sources(lake):
    path = lake / "source/olist_orders_dataset.csv"
    before = path.read_bytes()
    run(lake, generator=True, success=False)
    assert path.read_bytes() == before


def test_batch_integrity(lake):
    run(lake)
    folder = lake / "raw/2018-01"
    orders = read(folder / "orders.csv")
    items = read(folder / "order_items.csv")
    assert len(orders) == 300
    assert {o["order_id"] for o in orders} == {i["order_id"] for i in items}
    assert {o["customer_id"] for o in orders} == {c["customer_id"] for c in read(folder / "customers.csv")}
    assert {i["product_id"] for i in items} == {p["product_id"] for p in read(folder / "products.csv")}


def test_backfill_and_resume(lake):
    run(lake, "--backfill-through", "2018-03")
    batch = lake / "raw/2018-03"
    assert len(read(batch / "orders.csv")) == 900
    batch.rename(lake / "archive/2018-03")
    run(lake, "--interval", "0")
    run(lake)
    assert sorted(p.name for p in (lake / "raw").iterdir()) == ["2018-04"]
    run(lake, "--backfill-through", "2018-04", success=False)


def test_empty_items_keep_header(lake):
    path = lake / "source/olist_order_items_dataset.csv"
    header = path.read_text().splitlines()[0]
    path.write_text(header + "\n")
    run(lake)
    assert (lake / "raw/2018-01/order_items.csv").read_text().strip() == header
    assert not read(lake / "raw/2018-01/products.csv")


def test_missing_file_does_not_publish(lake):
    (lake / "source/olist_products_dataset.csv").rename(lake / "missing.csv")
    run(lake, success=False)
    assert not list((lake / "raw").iterdir())
