# Pipeline Spark : raw (CSV sur S3) -> nettoyage -> processed (Parquet sur S3)
# Question : la part de personnages feminins parmi les nouveaux personnages
# a-t-elle augmente entre 1930 et 2013, et DC ou Marvel en introduit-il plus ?
import sys, time
from datetime import datetime
from pyspark.sql import SparkSession, functions as F

# chemin de base, ex : s3a://monuser/bigdata_project  (en local : un dossier)
BASE = sys.argv[1] if len(sys.argv) > 1 else "s3a://CHANGE_MOI/bigdata_project"

spark = SparkSession.builder.appName("comics-pipeline").getOrCreate()
print("Debut :", datetime.now(), "| base =", BASE)
t0 = time.time()

# 1) lecture des CSV bruts
# escape='"' : sinon Spark utilise '\' comme caractere d'echappement par defaut
# et les noms du type "Wolverine (James \""Logan\"" Howlett)" sont mal lus
def lire(fichier, editeur):
    df = (spark.read.option("header", True).option("inferSchema", True)
          .option("escape", '"').csv(f"{BASE}/raw/{fichier}"))
    # Marvel a une colonne "Year", DC une colonne "YEAR" -> on harmonise
    if "Year" in df.columns:
        df = df.withColumnRenamed("Year", "YEAR")
    return df.withColumn("publisher", F.lit(editeur))

dc = lire("dc-wikia-data.csv", "DC")
marvel = lire("marvel-wikia-data.csv", "Marvel")
print("Lignes brutes : DC =", dc.count(), "| Marvel =", marvel.count())

df = dc.unionByName(marvel)
print("Total brut :", df.count())

# 2) nettoyage
# noms et urlslug : on enleve les antislash parasites (\/ et \")
df = (df.withColumn("name", F.regexp_replace("name", r"\\", ""))
        .withColumn("urlslug", F.regexp_replace("urlslug", r"\\", "")))

# page_id n'est unique que par wiki (476 ids en commun entre DC et Marvel)
print("Doublons (publisher, page_id) :", df.count() - df.dropDuplicates(["publisher", "page_id"]).count())

sans_annee = df.filter(F.col("YEAR").isNull()).count()
sans_sexe = df.filter(F.col("SEX").isNull()).count()
print("Lignes sans annee :", sans_annee, "| sans sexe :", sans_sexe)

df = df.filter(F.col("YEAR").isNotNull())
df = df.withColumn("sex", F.when(F.col("SEX") == "Male Characters", "Male")
                           .when(F.col("SEX") == "Female Characters", "Female")
                           .when(F.col("SEX").isNull(), "Unknown")
                           .otherwise("Other"))
df = df.withColumn("YEAR", F.col("YEAR").cast("int"))
df = df.withColumn("decade", (F.floor(F.col("YEAR") / 10) * 10).cast("int"))
print("Lignes apres nettoyage :", df.count())

clean = df.select("publisher", "page_id", "name", "ALIGN", "sex", "ALIVE",
                  "APPEARANCES", "YEAR", "decade")
clean.write.mode("overwrite").parquet(f"{BASE}/processed/characters_clean")

# 3) dataset final : % de femmes par editeur et decennie (hors Unknown/Other)
res = (clean.filter(F.col("sex").isin("Male", "Female"))
       .groupBy("publisher", "decade")
       .agg(F.count("*").alias("n"),
            F.sum(F.when(F.col("sex") == "Female", 1).otherwise(0)).alias("n_female"))
       .withColumn("pct_female", F.round(100 * F.col("n_female") / F.col("n"), 1))
       .orderBy("publisher", "decade"))
res.write.mode("overwrite").parquet(f"{BASE}/processed/female_share_by_decade")
res.show(30)

print("Fin :", datetime.now(), "| duree : %.1f s" % (time.time() - t0))
