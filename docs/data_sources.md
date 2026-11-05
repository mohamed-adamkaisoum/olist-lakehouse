# Sources Olist

Les chemins ci-dessous sont relatifs à `raw/olist/` dans S3, et à `data_lakehouse/raw/olist/` pour la copie locale.

| Sous-dossier | Fichier | Clé à vérifier dans Silver |
|---|---|---|
| orders | olist_orders_dataset.csv | order_id |
| order_items | olist_order_items_dataset.csv | order_id + order_item_id |
| payments | olist_order_payments_dataset.csv | order_id + payment_sequential |
| customers | olist_customers_dataset.csv | customer_id |
| products | olist_products_dataset.csv | product_id |
| sellers | olist_sellers_dataset.csv | seller_id |
| category_translation | product_category_name_translation.csv | product_category_name |

Une commande peut avoir plusieurs lignes et plusieurs paiements. Agréger chaque source au niveau de la commande avant de les rapprocher évite de multiplier les montants. Pour les analyses de récurrence, vérifier la distinction entre `customer_id` et `customer_unique_id`.
