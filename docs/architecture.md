# Olist local | Du CSV au risque de retard

Le profil synthétique utilise `data/` et le profil Kaggle utilise `data-kaggle/`. Dans les instructions génériques, remplacer le préfixe `data/` par le dossier choisi sur Windows. Le chemin dans les conteneurs reste `/opt/airflow/data`. Voir la [recette Kaggle](#7-recette-kaggle).

```text
data/source (quatre CSV Olist)
   │ simulate_stream.py
   ▼
data/raw/AAAA-MM  ── FileSensor ──► Bronze Delta (quatre tables)
   │                                      │ typage et jointures
   │                                      ▼
   │                                Silver Delta (articles)
   │                                      ├──► BI (CA et retards)
   │                                      └──► ML (probabilités et métriques)
   │                                            │
   │                         chaque traitement publie dans PostgreSQL
   │                         et dans data/gold_exports pour Power BI
   ▼
data/archive/AAAA-MM uniquement après succès des deux publications
```

Le flux est simulé par lots de fichiers. Par défaut, un lot représente un mois de commandes, avec le résultat final des livraisons déjà renseigné lorsqu'il existe. Le capteur attend un fichier et Spark traite un lot fini. Il n'y a donc aucun processus Spark permanent entre deux arrivées.

## 1. Lancement express avec PowerShell

Ouvrir PowerShell à la racine du projet. Il faut Docker Desktop en mode conteneurs Linux avec Compose et Python 3.10 ou ultérieur sur Windows. Prévoir environ 8 Go de mémoire pour Docker, deux cœurs disponibles et plusieurs Go de disque. Java, Spark et les bibliothèques Python de traitement restent dans l'image.

### Démo synthétique depuis un dépôt vide sans .env

```powershell
Start-Process "$env:ProgramFiles\Docker\Docker\Docker Desktop.exe"
docker info
Copy-Item .env.example .env
# Remplir les trois valeurs vides de .env avec des chaînes hexadécimales distinctes.
# Générer une valeur à la fois avec la commande suivante.
python -c "import secrets; print(secrets.token_hex(32))"
notepad .env
python scripts/setup_sample_data.py
docker compose up -d --build
docker compose ps -a
python scripts/simulate_stream.py
```

Si Docker Desktop tourne déjà, sauter la première ligne. Attendre que la section Server de docker info réponde avant de continuer. Le premier build télécharge notamment Airflow, Java et PySpark. Il peut prendre plusieurs minutes. Le générateur refuse d'écraser les sources. Pour reprendre une démo existante, conserver data et utiliser uniquement les commandes suivantes.

```powershell
docker compose up -d
python scripts/simulate_stream.py
```

1. Ouvrir [Airflow local](http://127.0.0.1:8088) avec **admin** et le mot de passe AIRFLOW_ADMIN_PASSWORD défini dans .env. Attendre que le serveur soit prêt et que le DAG **olist_lakehouse** apparaisse. Le service init doit avoir quitté avec le code 0.
2. Dans Grid, suivre **attente → lot → bronze → silver → gold → ml → archive**. Cliquer sur une case puis Logs pour voir le détail. Le planificateur démarre seul. Le capteur sonde toutes les cinq secondes. Une nouvelle exécution en attente après une colonne verte est normale.
3. Vérifier la présence de data/archive/AAAA-MM et des quatre CSV dans data/gold_exports. Après l'archivage, exécuter les contrôles ci-dessous.

```powershell
python scripts/check_results.py
docker compose exec -T db psql -U olist -d olist -c "TABLE gold.monthly_lateness"
docker compose exec -T db psql -U olist -d olist -c "TABLE gold.ml_metrics"
```

Pour envoyer tous les mois restants avec 15 secondes d'intervalle, utiliser `python scripts/simulate_stream.py --interval 15`. Avec 0, tous les lots sont déposés à la suite. Le DAG les traite un par un. Attendre la fin de la file avant le contrôle. Pour arrêter les services en conservant la base, exécuter `docker compose down`. Éviter l'option -v qui supprimerait les volumes.

### Utiliser les quatre fichiers Kaggle

Dans un projet neuf, remplacer la génération par la copie des fichiers décompressés dans data/source. Les noms attendus sont olist_orders_dataset.csv, olist_order_items_dataset.csv, olist_customers_dataset.csv et olist_products_dataset.csv. Garder les en-têtes Olist, y compris l'orthographe originale de product_name_lenght. L'encodage attendu est UTF-8 avec séparateur virgule.

#### Reproduire le chargement Kaggle dans un dépôt neuf

Les commandes suivantes supposent un dossier data-kaggle neuf, sans fichier .env existant, et des ports libres. Si la démo est active, terminer ses lots et exécuter `docker compose down` avant de changer de profil. Le fichier .env sélectionne un projet Compose et des volumes distincts. La démo conserve ses fichiers et ses volumes.

```powershell
Copy-Item .env.example .env
# Remplir les trois valeurs vides comme dans la démo et modifier les deux premières lignes.
# COMPOSE_PROJECT_NAME=olist-kaggle
# OLIST_DATA_DIR=./data-kaggle
notepad .env
$zip = Join-Path $env:TEMP 'olist-kaggle-real.zip'
curl.exe -fLsS --retry 2 https://www.kaggle.com/api/v1/datasets/download/olistbr/brazilian-ecommerce -o $zip
Get-FileHash $zip -Algorithm SHA256
python -c "import zipfile,sys; z=zipfile.ZipFile(sys.argv[1]); assert z.testzip() is None; [z.extract('olist_'+t+'_dataset.csv','data-kaggle/source') for t in ['orders','order_items','customers','products']]" $zip
docker compose up -d --build
python scripts/simulate_stream.py --backfill-through 2018-09
python scripts/simulate_stream.py
```

Le premier appel regroupe tous les mois jusqu’à la borne incluse dans la partition 2018-09. Le marqueur _history suit les CSV jusqu’à l’archive et empêche le simulateur de republier ces mois. Le second appel dépose octobre. Le mois d’achat dans les graphiques est calculé depuis chaque commande, indépendamment du nom du lot. Pour simuler 25 arrivées sur un lac vierge, remplacer les deux appels par `python scripts/simulate_stream.py --interval 15`.

Après chargement, conserver .env et utiliser `docker compose up -d` si besoin. Attendre les deux archives puis lancer `python scripts/check_full_source.py`. Pour changer de profil, arrêter Compose sans supprimer les volumes, conserver une copie privée du .env du profil et restaurer le fichier correspondant à la base souhaitée. Les mots de passe sont définis au premier démarrage de chaque base.

### Connexion à Power BI Desktop

- Dans Accueil → Obtenir des données → Base de données PostgreSQL, saisir **127.0.0.1:5433**, base **olist**, mode Importer. Choisir l'authentification Base de données avec **olist** et le mot de passe POSTGRES_PASSWORD du fichier .env. Pour cette base de démonstration sur la boucle locale, accepter la connexion locale sans chiffrement si Power BI le demande.
- Dans le navigateur, développer **gold** et sélectionner les quatre tables finales. Ignorer public, utilisé par Airflow, et les éventuelles tables temporaires suffixées _stage. Charger après l'archivage puis utiliser Actualiser à chaque nouveau mois.
- Variante CSV dans Obtenir des données → Texte/CSV. Importer séparément chaque fichier de data/gold_exports, en UTF-8 avec virgule. Dans Transformer les données, supprimer une éventuelle étape Type modifié erronée et appliquer le type Nombre décimal avec paramètres régionaux Anglais (États-Unis) aux colonnes avec point décimal. Conserver purchase_month en texte AAAA-MM et order_id en texte.
- Pour une matrice, placer customer_state en lignes, product_category_name en colonnes et la somme de revenue_brl en valeurs. Pour une courbe, utiliser purchase_month en abscisse. Formater la mesure ci-dessous en pourcentage afin de pondérer chaque mois par le nombre de commandes. Adapter la virgule en fonction de la configuration DAX et vérifier le nom de la table importée.

```dax
Taux de retard = DIVIDE(SUM(monthly_lateness[late_count]), SUM(monthly_lateness[orders_count]))
```

Les quatre tables ont des granularités différentes. Les laisser indépendantes. Une sélection d'État ne filtre donc pas la courbe mensuelle nationale. Pour examiner le modèle, filtrer les prédictions sur split = test et afficher les probabilités décroissantes avec is_late.

## 2. Journal de construction

1. **Inventaire local.** Vérification de Docker Desktop et des ports. Le port 8080 était déjà occupé, donc Airflow est publié sur 8088 et PostgreSQL sur 5433 uniquement sur la machine locale.
2. **Environnement.** Construction d'une image commune avec Airflow 2.10.5, Python 3.11 et Java 17. PySpark 3.5.5 utilise les JAR Delta 3.3.1 pour Scala 2.12, delta-storage et le pilote PostgreSQL 42.7.5. Les JAR sont téléchargés à la construction et chargés au démarrage de chaque session.
3. **Source et arrivée.** Création d'un jeu reproductible de quatre mois et du découpage mensuel. Les fichiers sont préparés à côté de raw puis le répertoire complet est renommé, ce qui évite la lecture d'un fichier en cours de copie.
4. **Persistance.** PostgreSQL héberge les métadonnées Airflow dans public et les résultats métier dans gold. Les volumes Docker conservent la base et les journaux. Le dossier data partagé expose les fichiers sur Windows.
5. **Transformations.** Bronze conserve les chaînes originales et la provenance. Silver transforme les types et joint uniquement les références du même lot. Gold relit tout Silver pour recalculer les agrégats cumulés.
6. **Prédiction.** Regroupement par commande avant séparation chronologique. Le modèle apprend sur les premières observations et est évalué sur les plus récentes.
7. **Orchestration et recette.** Chaînage des tâches, détection du mois puis archivage uniquement après succès. Le contrôle indépendant recalcule les indicateurs depuis les archives et compare les sorties SQL et CSV.

## 3. Cartographie et fonctions

Les fichiers générés sous data sont des données d'exécution. Les fichiers maintenus dans le dépôt sont détaillés ici.

### Infrastructure

- **Dockerfile** assemble la JVM et l'environnement Python dans l'image Airflow. Il vérifie les imports au build pour détecter tôt une dépendance manquante.
- **docker-compose.yml** définit db, init, web et scheduler. Init migre la base et crée le compte de démo, puis LocalExecutor lance les tâches dans le conteneur scheduler.
- **.dockerignore** limite le contexte de construction au Dockerfile. Une arrivée de CSV ne déclenche donc aucun transfert du lac au constructeur.
- **.gitignore** exclut les données, les caches Python et le fichier .env. Les CSV et journaux Delta restent locaux.
- **docs/architecture.md** réunit la procédure et les définitions métier. Il sert aussi de support de recette et de dépannage.

### Entrées et orchestration

- **scripts/setup_sample_data.py** reproduit les colonnes des quatre CSV sans bibliothèque externe. `generate()` crée des identifiants liés, des commandes multiarticles, des annulations et des délais variables avec une graine fixe, puis le bloc principal écrit les quatre tables.
- **scripts/simulate_stream.py** rejoue l'historique par mois d'achat. `read(name)` parcourt le CSV source et `write(folder, name, rows)` écrit un sous-ensemble avec son en-tête, même vide. `main()` saute les mois présents dans raw ou archive et `publish(month, orders)` sélectionne les articles, clients et produits associés avant publication.
- **dags/olist_lakehouse_dag.py** configure le FileSensor et la planification continue avec une seule exécution active. `select_batch()` renvoie le premier mois complet trié, transmis par XCom aux quatre processus Python. `archive(batch)` déplace le dossier du mois après le succès du ML.

- **scripts/paths.py** résout le répertoire partagé par le simulateur et les contrôles. Il lit OLIST_DATA_DIR dans l’environnement ou dans .env, avec data par défaut.
- **.env** configure le profil local Kaggle et son répertoire. Ce fichier est ignoré par Git et se recrée avec les commandes ci-dessus.
- **scripts/check_full_source.py** s’utilise sur l’intégralité du jeu réel après archivage. `verify_sources()` confronte le contenu des archives aux quatre sources, `verify_sales()` recalcule le CA et le fret par groupe et `verify_model()` contrôle les cibles, la séparation chronologique et la ROC AUC par classement. Il appelle ensuite les contrôles SQL et CSV habituels.

### Traitements et recette

- **jobs/common.py** centralise les accès techniques. `session()` valide le mois reçu en argument, initialise Spark local sur deux threads et ferme la JVM Spark en sortie de traitement, tandis que `save_batch(df, path, batch)` remplace la seule partition visée et `silver(spark)` relit l'historique. `publish(name, df)` écrit par JDBC dans une table intermédiaire, extrait celle-ci en CSV via COPY, remplace le contenu SQL dans une transaction puis renomme le fichier temporaire.
- **jobs/01_bronze_ingestion.py** conserve quatre tables Delta dans data/lakehouse/bronze. `ingest(spark, batch)` lit les CSV avec en-tête et ajoute ingestion_timestamp et batch_id avant écriture.
- **jobs/02_silver_cleaning.py** construit la table Delta data/lakehouse/silver. `source(name, *keys)` isole le mois et retire les clés nulles et doublons. `clean(spark, batch)` type les dates et montants, effectue les jointures gauches et calcule les variables métier.
- **jobs/03_gold_bi.py** dessert les deux visuels commerciaux. `aggregate(spark)` additionne les montants des lignes livrées par État et catégorie, puis compte les commandes évaluables par mois d'achat.
- **jobs/04_ml_late_prediction.py** réentraîne une forêt de 60 arbres sur l'historique disponible. `features(spark)` produit un tableau pandas par commande et `fit_score(df)` ajoute probabilités et segments puis renvoie les effectifs et métriques. `run(spark, batch)` convertit ces deux résultats en DataFrames Spark pour publication.
- **scripts/check_results.py** assure une vérification indépendante avec Python et le client psql du conteneur. `read(path)` parcourt les CSV et `exported(name)` compare les lignes aux résultats PostgreSQL indépendamment de leur ordre. `check()` confronte les totaux, les retards, les identifiants et le score de Brier aux valeurs recalculées.

## 4. Lire les résultats et comprendre les limites

**Exemple.** Une commande contient deux articles à 40 et 60 BRL avec 5 et 8 BRL de fret. Silver contient deux lignes de 45 et 68 BRL avec le même order_total de 113 BRL. Additionner order_total donnerait 226 BRL. Gold additionne donc les prix de ligne pour le CA de 100 BRL et compte une seule commande pour les délais.

| Table SQL et fichier CSV homonyme | Une ligne représente | Interprétation |
|---|---|---|
| gold.revenue_by_state_category | Un État et une catégorie | revenue_brl hors fret, freight_brl et total_brl pour les commandes livrées |
| gold.monthly_lateness | Un mois d'achat | late_count divisé par orders_count sur les seules commandes évaluables |
| gold.ml_late_predictions | Une commande hors annulation ou indisponibilité | late_probability entre 0 et 1, cible observée si connue, split et mois d'exécution |
| gold.ml_metrics | Le dernier entraînement | Taille des deux groupes, aire sous la courbe ROC et erreur de Brier |

- Les dates sont interprétées comme des horodatages locaux sans décalage, avec Spark réglé sur UTC pour préserver les jours. delivery_days mesure la différence de dates calendaires. is_late vaut 1 quand le jour livré dépasse le jour promis, 0 sinon. Une commande non livrée, une date manquante ou une livraison antérieure à l'achat exclut la commande du calcul du retard. Une commande sans article est conservée par jointure gauche.
- Le modèle utilise l'État, le délai promis, le poids, le fret, les prix et le nombre d'articles. La date de livraison réelle et le statut final ne sont pas des variables explicatives. Les données agrégées tiennent en mémoire pour ce projet local. Le modèle est recalculé à chaque lot et seuls les résultats du dernier calcul sont conservés.
- La séparation est chronologique sur les commandes étiquetées, 80 % pour train et le reste pour test. Les prédictions train sont calculées sur les exemples déjà vus. pending désigne une commande sans cible connue. Si le groupe d'entraînement contient moins de deux classes, split vaut unscored et les probabilités restent vides. Les effectifs indiquent alors la découpe envisagée.
- Une ROC AUC proche de 1 indique un bon classement des retards. Elle reste vide si le test ne contient qu'une classe. Le score de Brier est la moyenne des écarts au carré entre probabilité et cible, plus faible est meilleur. Cette simulation rétrospective suppose que les cibles historiques sont disponibles. En production il faudrait respecter leur date effective de disponibilité, suivre les dérives et valider sur des périodes ultérieures.

## 5. Exploitation

Les lots sont supposés immuables, avec une commande dans un seul mois et une seule version par clé. Les clés sont order_id, le couple order_id et order_item_id, customer_id et product_id. En cas de doublons contradictoires, la version retenue n'est pas garantie. Les partitions Delta permettent de rejouer un mois sans ajout en double. Conserver les dossiers _delta_log avec leurs fichiers Parquet.

La transaction SQL protège une table à la fois. Les quatre tables et les fichiers ne basculent pas tous en même temps. Actualiser Power BI après l'archivage. Le schéma gold et les identifiants de démonstration sont réservés à ce PC. Ne pas exposer ces services sur Internet.

En cas d'erreur, ouvrir les logs de la première tâche rouge. Le DAG réessaie une fois après 20 secondes puis la planification continue reprend le plus ancien lot encore présent. Pour une erreur persistante, mettre le DAG en pause, corriger la cause, vérifier que les quatre fichiers sont présents puis réactiver le DAG. Fermer un CSV ouvert dans Excel si le remplacement du fichier échoue sous Windows.

```powershell
docker compose ps -a
docker compose logs --tail 60 init scheduler web
docker compose exec scheduler airflow dags list-import-errors
Get-ChildItem .\data\raw -Recurse
```

Si un mois est déjà archivé, le simulateur l'ignore. Pour une démonstration de reprise, attendre une file vide et déplacer le dernier dossier archivé complet vers raw avec son nom d'origine. Ne pas republier simultanément le même mois depuis deux terminaux.

## 6. Recette synthétique

Le premier passage sur janvier 2018 synthétique a pris 77 secondes du début du DAG à l'archivage, hors construction de l'image et démarrage des services. Les 300 commandes ont donné 464 lignes d'articles, 283 commandes évaluables, 47 retards et 64 947,80 BRL de CA hors fret. Le contrôle indépendant a retrouvé les mêmes valeurs. Ce temps est une mesure sur la machine de développement.

Le simulateur a aussi été testé sur les quatre mois dans un dossier temporaire. Des essais de la fonction de prédiction ont couvert un historique vide, une classe unique et une commande en attente. Ces essais ne valident ni les performances sur les données réelles ni la connexion dans Power BI Desktop.

Après février, les deux lots archivés représentent 600 commandes, dont 573 évaluables et 108 retards. Le contrôle a confirmé 137 473,25 BRL de CA cumulé et la concordance des quatre tables avec les CSV. La forêt a utilisé 458 commandes pour apprendre et 115 pour le test. Le deuxième DAG a duré 75 secondes. Dans le profil de démo, la prochaine exécution du simulateur déposera mars.

## 7. Recette Kaggle

**Source.** [Brazilian E-Commerce Public Dataset by Olist sur Kaggle](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce). Téléchargement direct via l’API publique de Kaggle. L’archive ZIP de 44 717 580 octets a passé le contrôle CRC interne. Son SHA-256 local est `967e41e04fc306fe604e2a693f488995a8b41e5047418f8a5c8e4abd6deca784`. Cette empreinte identifie la copie testée et permet de détecter une éventuelle évolution de la source.

**Périmètre.** Les quatre tables demandées contiennent 99 441 commandes, 112 650 lignes d’articles, 99 441 clients et 32 951 produits. Le nombre de lignes clients correspond aux customer_id, plusieurs achats pouvant partager un customer_unique_id. Les dates d’achat couvrent 25 mois distincts de septembre 2016 à octobre 2018. Novembre 2016 est absent des sources.

**Déroulement du test.** Le projet Compose olist-kaggle exploite sa propre base et son propre volume de logs. Le chargement initial groupé a déposé 99 437 commandes et tous les articles. Le simulateur a ensuite déposé quatre commandes annulées en octobre 2018, avec de simples en-têtes pour les articles et les produits. Cette stratégie teste la reprise incrémentale et le cas d’un mois vide de ventes. Elle ne mesure pas la durée de 25 exécutions mensuelles successives.

### Indicateurs de référence

| Indicateur | Valeur | Contrôle |
|---|---:|---|
| Commandes livrées | 96 478 | Statut delivered |
| Commandes évaluables | 96 470 | Huit livraisons sans date réelle exclues |
| Livraisons tardives | 6 534 | Jour de livraison strictement après le jour promis |
| Taux global pondéré | 6,7731 % | 6 534 / 96 470 |
| CA marchandises | 13 221 498,11 BRL | Somme de price sur articles livrés |
| Fret | 2 198 275,64 BRL | Somme de freight_value sur ces mêmes lignes |
| Total avec fret | 15 419 773,75 BRL | CA et fret réunis |

**Lecture BI.** Le calcul indépendant a reproduit les 1 388 couples État et catégorie au centime près. Les 610 fiches produits sans catégorie sont regroupées sous « inconnue ». Le CA est la valeur des articles livrés, sans rapprochement avec les paiements. Le taux apparaît sur 23 mois. Septembre et octobre 2018 n’ont aucune livraison évaluable. Les afficher à 0 % laisserait croire que toutes les livraisons étaient à l’heure. Septembre 2016 affiche 100 % avec une seule commande évaluable. Toujours présenter le dénominateur à côté du taux. En mars 2018, 1 328 commandes sur 7 003 sont en retard, soit 18,96 %.

### Évaluation du modèle

Les 625 commandes annulées et les 609 indisponibles sont exclues. Sur les 98 207 commandes restantes, 1 737 n’ont pas de cible observable. Le modèle leur attribue une probabilité avec le segment pending, qui peut aussi correspondre à une livraison mal renseignée. Les 96 470 commandes étiquetées sont triées par date d’achat et identifiant.

| Mesure | Résultat |
|---|---:|
| Apprentissage | 77 176 commandes, 7,59 % de retards |
| Test chronologique | 19 294 commandes, dont 674 retards (3,49 %) |
| ROC AUC de la forêt | 0,5959 |
| Brier de la forêt | 0,04323 |
| Brier avec probabilité constante de 7,59 % | 0,03539 |

**Interprétation.** Le modèle a une capacité de classement faible. Sur la période de test, prédire pour tous le taux de retard de l’apprentissage donne une erreur quadratique plus faible que la forêt. La fréquence des retards baisse sensiblement entre les périodes. Les probabilités sont exploitables pour étudier le modèle dans Power BI, mais ne suffisent pas à justifier des alertes opérationnelles. Avant déploiement, comparer plusieurs fenêtres temporelles, vérifier la calibration et tester des variables disponibles à l’achat comme la distance vendeur-client.

### Résultat des contrôles exécutés

Les deux exécutions Airflow ont réussi en 101 et 93 secondes, hors démarrage des services. Après archivage des deux dossiers, le capteur attend une nouvelle arrivée. Tous les mois disponibles sont traités.

- Relecture Spark au format Delta des quatre tables Bronze avec les mêmes effectifs que les sources. Silver contient 113 425 lignes pour 99 441 commandes distinctes, soit les 112 650 articles et 775 commandes sans article conservées par jointure gauche. Les huit livraisons sans date ont bien une cible nulle.
- La commande `python scripts/check_full_source.py` a vérifié la correspondance des archives avec les sources, les montants par groupe, les 23 taux mensuels, les cibles, les segments, la ROC AUC et le Brier. Les quatre exports correspondent ligne par ligne aux tables SQL, quel que soit leur ordre. Les montants et taux de retard sont restés inchangés après octobre.
- Les ROC AUC des deux passages diffèrent de moins de 0,000001 malgré des indicateurs métier identiques. Les valeurs affichées sont arrondies. La validation porte sur les données et les exports. La connexion dans Power BI Desktop reste à tester.
