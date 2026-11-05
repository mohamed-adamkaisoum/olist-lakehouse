# E-commerce Lakehouse — Olist

Projet portfolio de Data Engineering : transformer les données e-commerce Olist en tables analytiques pour suivre les ventes, les paiements et les délais de livraison.

**État actuel :** structure du dépôt et préparation des sources. Les traitements Databricks et le rapport Power BI restent à développer.

```text
CSV Olist → AWS S3 (raw) → Databricks / PySpark
                                ↓
                      Delta Bronze → Silver → Gold → Power BI
```

- **S3 raw** : fichiers sources d’origine sous `raw/olist/`, un dossier par source.
- **Bronze** : ingestion des sources avec leurs métadonnées.
- **Silver** : types, clés, déduplication et contrôles qualité.
- **Gold** : tables analytiques et indicateurs pour Power BI.

Les sept sources retenues sont les commandes, lignes de commande, paiements, clients, produits, vendeurs et traductions de catégories. La copie locale `data_lakehouse/` et les identifiants cloud sont exclus de Git.

Le dossier [docs](docs/data_sources.md) décrit les sources et les clés à vérifier. Les traitements seront versionnés dans `notebooks/`, les contrôles reproductibles dans `tests/` et les livrables de restitution dans `powerbi/`.

Premier jalon : lire les commandes depuis S3, enregistrer la provenance dans une table Delta Bronze et vérifier qu’une relance ne crée aucun doublon.
