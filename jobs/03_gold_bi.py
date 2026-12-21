from pyspark.sql import functions as F
from common import publish, session, silver


def aggregate(spark):
    lines = silver(spark).cache()
    revenue = (lines.filter("order_status = 'delivered' AND price IS NOT NULL")
               .groupBy("customer_state", "product_category_name")
               .agg(F.sum("price").alias("revenue_brl"), F.sum("freight_value").alias("freight_brl"),
                    F.sum("line_total").alias("total_brl")))
    publish("revenue_by_state_category", revenue)
    late = (lines.filter("is_late IS NOT NULL").dropDuplicates(["order_id"])
            .groupBy("purchase_month").agg(F.count("*").alias("orders_count"),
                                            F.sum("is_late").alias("late_count"),
                                            F.avg("is_late").alias("late_rate")))
    publish("monthly_lateness", late.orderBy("purchase_month"))


if __name__ == "__main__":
    with session() as (spark, batch):
        aggregate(spark)
