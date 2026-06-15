from pyspark.sql import SparkSession
from pyspark.sql.functions import sum

# Création de la session Spark
spark = (
    SparkSession.builder
    .appName("PipelineTransactions")
    .config(
        "spark.jars.packages",
        "org.postgresql:postgresql:42.7.3"
    )
    .config(
        "spark.jars.ivy",
        "/tmp/ivy"
    )
    .getOrCreate()
)

# Lecture du fichier CSV depuis HDFS
df = spark.read.csv(
    "hdfs://namenode:9000/transactions/transactions.csv",
    header=True,
    inferSchema=True
)

print("===== Données brutes =====")
df.show()

# Filtrer les transactions supérieures à 500 €
df_filtre = df.filter(df.montant > 500)

print("===== Transactions > 500 € =====")
df_filtre.show()

# Agrégation : somme des montants par type
df_agrege = (
    df.groupBy("type")
    .agg(sum("montant").alias("montant_total"))
)

print("===== Montant total par type =====")
df_agrege.show()

# Paramètres PostgreSQL
jdbc_url = "jdbc:postgresql://postgres:5432/bank"

connection_properties = {
    "user": "postgres",
    "password": "postgres",
    "driver": "org.postgresql.Driver"
}

# Écriture dans PostgreSQL
(
    df_agrege.write
    .jdbc(
        url=jdbc_url,
        table="transactions_resume",
        mode="overwrite",
        properties=connection_properties
    )
)

print("Les données ont été chargées dans PostgreSQL.")

# Arrêt de Spark
spark.stop()