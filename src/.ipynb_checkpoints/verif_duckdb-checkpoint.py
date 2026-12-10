# Verification independante avec DuckDB : on repart des CSV BRUTS
# (pas du resultat Spark) et on recalcule le % de femmes chez DC dans les annees 1980
import time
from datetime import datetime
import duckdb

RAW = "s3://CHANGE_MOI/bigdata_project/raw"   # <- mettre son bucket

con = duckdb.connect()
con.execute("INSTALL httpfs; LOAD httpfs;")
con.execute("""CREATE SECRET (TYPE s3, PROVIDER credential_chain,
               ENDPOINT getenv('AWS_S3_ENDPOINT'), URL_STYLE 'path')""")

print("Debut :", datetime.now())
t0 = time.time()
r = con.execute(f"""
    SELECT count(*) FILTER (WHERE SEX = 'Female Characters') AS n_female,
           count(*) FILTER (WHERE SEX IN ('Male Characters','Female Characters')) AS n,
           round(100.0 * n_female / n, 1) AS pct_female
    FROM read_csv('{RAW}/dc-wikia-data.csv', header=true)
    WHERE YEAR BETWEEN 1980 AND 1989
""").fetchall()
print("DC annees 1980 (DuckDB, depuis le brut) :", r)
print("duree : %.2f s" % (time.time() - t0))

# lecture du resultat Spark pour comparer
r2 = con.execute(f"""
    SELECT * FROM read_parquet('{RAW.replace('/raw', '/processed')}/female_share_by_decade/*.parquet')
    WHERE publisher = 'DC' AND decade = 1980
""").fetchall()
print("Meme chiffre dans la sortie Spark :", r2)

# Mesure pour le rapport : meme calcul complet (2 editeurs, toutes decennies) en DuckDB
t1 = time.time()
con.execute(f"""
    SELECT publisher, YEAR // 10 * 10 AS decade, count(*) AS n,
           round(100.0 * count(*) FILTER (WHERE SEX = 'Female Characters') / count(*), 1) AS pct_female
    FROM (SELECT 'DC' AS publisher, SEX, YEAR FROM read_csv('{RAW}/dc-wikia-data.csv', header=true)
          UNION ALL
          SELECT 'Marvel', SEX, "Year" FROM read_csv('{RAW}/marvel-wikia-data.csv', header=true))
    WHERE YEAR IS NOT NULL AND SEX IN ('Male Characters', 'Female Characters')
    GROUP BY 1, 2 ORDER BY 1, 2
""").fetchall()
print("Calcul complet en DuckDB : %.2f s (a comparer a la duree Spark)" % (time.time() - t1))
print("Fin :", datetime.now())
