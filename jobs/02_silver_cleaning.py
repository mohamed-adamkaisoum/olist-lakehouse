from pyspark.sql import functions as F, Window
from common import LAKE, save_batch, session


def clean(spark, batch):
    def source(name, *keys):
        return (spark.read.format("delta").load(str(LAKE / "bronze" / name))
                .filter(F.col("batch_id") == batch).dropna(subset=list(keys))
                .dropDuplicates(list(keys)))

    orders = source("orders", "order_id")
    for field in ("order_purchase_timestamp", "order_approved_at", "order_delivered_carrier_date",
                  "order_delivered_customer_date", "order_estimated_delivery_date"):
        orders = orders.withColumn(field, F.to_timestamp(field))
    items = source("order_items", "order_id", "order_item_id").selectExpr(
        "order_id", "int(order_item_id) order_item_id", "product_id",
        "cast(price as decimal(12,2)) price", "cast(freight_value as decimal(12,2)) freight_value")
    customers = source("customers", "customer_id").select("customer_id", "customer_state", "customer_unique_id")
    products = source("products", "product_id").selectExpr(
        "product_id", "product_category_name", "int(product_weight_g) product_weight_g")
    actual = F.to_date("order_delivered_customer_date")
    eta = F.to_date("order_estimated_delivery_date")
    purchase = F.to_date("order_purchase_timestamp")
    delivered = (F.col("order_status") == "delivered") & (actual >= purchase)
    lines = (orders.join(items, "order_id", "left").join(customers, "customer_id", "left")
             .join(products, "product_id", "left")
             .fillna({"customer_state": "NA", "product_category_name": "inconnue"})
             .withColumn("line_total", F.col("price") + F.col("freight_value"))
             .withColumn("order_total", F.sum("line_total").over(Window.partitionBy("order_id")))
             .withColumn("purchase_month", F.date_format(purchase, "yyyy-MM"))
             .withColumn("delivery_days", F.when(delivered, F.datediff(actual, purchase)))
             .withColumn("promised_days", F.datediff(eta, purchase))
             .withColumn("is_late", F.when(delivered & (eta >= purchase), (actual > eta).cast("int"))))
    save_batch(lines, LAKE / "silver", batch)


if __name__ == "__main__":
    with session() as args:
        clean(*args)
