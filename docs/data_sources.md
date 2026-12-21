# Olist data contract

Download the [Brazilian E-Commerce Public Dataset by Olist](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) or generate fixtures locally. Place these four UTF-8 files in `<OLIST_DATA_DIR>/source/`. Keep the original headers and comma delimiter. Store IDs and postal prefixes as strings.

| File | Key within a batch | Reference rows |
| --- | --- | ---: |
| olist_orders_dataset.csv | order_id | 99,441 |
| olist_order_items_dataset.csv | order_id, order_item_id | 112,650 |
| olist_customers_dataset.csv | customer_id | 99,441 |
| olist_products_dataset.csv | product_id | 32,951 |

Use customer_unique_id for repeat purchases. Product references may recur across batches. Each order belongs to one purchase month.

Revenue sums delivered item prices. Freight is separate. Payments, sellers and translations are outside this release. Joining payments directly to items could multiply amounts for orders with several of each.

The original dataset and its license are available on Kaggle. Source data, tables and generated exports stay local.
