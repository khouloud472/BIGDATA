import time
import json
import matplotlib.pyplot as plt
import seaborn as sns
from pyspark.sql import SparkSession
from pyspark.sql.functions import hour, col
from pyspark.sql.types import StructType, StructField, StringType, TimestampType, IntegerType  # Corrected imports

# Créer une session Spark
spark = SparkSession.builder \
    .appName("WarImpactOnCommodities") \
    .getOrCreate()

# Définir le schéma pour le fichier JSON afin d'éviter les problèmes de colonnes corrompues
schema = StructType([
    StructField("ts", TimestampType(), True),  # Corrected TimestampType
    StructField("source", StringType(), True),  # Corrected StringType
    StructField("headline", StringType(), True),  # Corrected StringType
    StructField("region", StringType(), True),  # Corrected StringType
    StructField("predicted_impact", StringType(), True)  # Corrected StringType
])

# Lire le fichier JSON depuis le système de fichiers local en mode "PERMISSIVE" pour ignorer les lignes corrompues
df = spark.read.schema(schema).option("mode", "PERMISSIVE").json("/mnt/c/Users/khouloud/ensi-war-impact/scraper/scraper_output.json")

# Afficher les premières lignes du DataFrame
df.show()

# 1. Nombre d'événements par source
source_count = df.groupBy("source").count().toPandas()
plt.figure(figsize=(12, 6))
sns.barplot(x="count", y="source", data=source_count, palette="viridis")
plt.title("Nombre d'événements par source d'information")
plt.xlabel("Nombre d'événements")
plt.ylabel("Source")
plt.show()

# 2. Nombre d'événements par région
region_count = df.groupBy("region").count().toPandas()
plt.figure(figsize=(8, 5))
sns.barplot(x="count", y="region", data=region_count, palette="Blues_d")
plt.title("Nombre d'événements par région géopolitique")
plt.xlabel("Nombre d'événements")
plt.ylabel("Région")
plt.show()

# 3. Impact sur les matières premières - exemple pour "oil_up"
oil_up_count = df.filter(df.predicted_impact == "oil_up").count()
print(f"Nombre d'événements avec impact sur le pétrole ('oil_up'): {oil_up_count}")

# 4. Distribution des événements par heure
df_with_hour = df.withColumn("hour", hour(df.ts))
hour_distribution = df_with_hour.groupBy("hour").count().toPandas()

plt.figure(figsize=(12, 6))
sns.barplot(x="hour", y="count", data=hour_distribution, palette="coolwarm")
plt.title("Distribution des événements par heure (générale)")
plt.xlabel("Heure de la journée")
plt.ylabel("Nombre d'événements")
plt.show()

# 5. Analyse de l'impact géopolitique sur les matières premières : focus sur "Middle East"
df_middle_east = df.filter(df.region == "Middle East")
impact_distribution = df_middle_east.groupBy("predicted_impact").count().toPandas()

plt.figure(figsize=(12, 6))
sns.barplot(x="predicted_impact", y="count", data=impact_distribution, palette="dark:blue_r")
plt.title("Impact géopolitique sur les matières premières - Moyen-Orient")
plt.xlabel("Impact prédictif sur les matières premières")
plt.ylabel("Nombre d'événements")
plt.show()

# 6. Sentiment Analysis (exemple, besoin de bibliothèque NLP comme TextBlob ou VADER)
# Ceci pourrait être intégré pour analyser les sentiments (positifs, négatifs, neutres) des événements.
# Il faut extraire les titres d'articles et analyser leur sentiment vis-à-vis des matières premières

# Fermer la session Spark
spark.stop()
