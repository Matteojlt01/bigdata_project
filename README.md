# bigdata_project

## Auteurs
- JOUAULT Matteo
- MBOUNTCHA LOIC JUNIOR

## Prérequis
- Compte Onyxia (onyxia.adm.adaltas.cloud), service **Jupyter-pyspark** lancé depuis le catalogue
- Spark 4 (fourni par le service), `aws` CLI (fournie), `pip install duckdb matplotlib`

## Dataset
- Nom : FiveThirtyEight – Comic Characters (personnages DC et Marvel, wikis Fandom)
- URL : https://github.com/fivethirtyeight/data/tree/master/comic-characters
- Licence : CC BY 4.0
- Téléchargé le : 10/12/2026
- Taille : 3,4 Mo (dc-wikia-data.csv 1,1 Mo + marvel-wikia-data.csv 2,3 Mo), 23 272 lignes

## Problématique
La part de personnages féminins parmi les nouveaux personnages de comics a-t-elle augmenté entre 1930 et 2013 ?
DC en a-t-il introduit plus que Marvel ? On calcule le % de femmes par éditeur et par décennie.

## Chemins S3
- Bucket : `user-m-jouault-ece`
- Données brutes : `s3://user-m-jouault-ece/bigdata_project/raw/`
- Données traitées : `s3://user-m-jouault-ece/bigdata_project/processed/characters_clean/` et `.../processed/female_share_by_decade/` (Parquet)

## Reproduction (dans un terminal du service Jupyter-pyspark)
```bash
git clone https://github.com/Matteojlt01/bigdata_project.git && cd bigdata_project
export U=user-m-jouault-ece        # remplacer par son propre bucket
# 1. téléchargement + dépôt des données brutes sur S3
mkdir -p data && cd data
wget https://raw.githubusercontent.com/fivethirtyeight/data/master/comic-characters/dc-wikia-data.csv
wget https://raw.githubusercontent.com/fivethirtyeight/data/master/comic-characters/marvel-wikia-data.csv
cd .. && aws s3 cp data/ s3://$U/bigdata_project/raw/ --recursive
# 2. pipeline Spark (nettoyage + agrégation, écrit le Parquet dans processed/)
BUCKET=$U bash src/run_spark.sh
# 3. vérification indépendante avec DuckDB (repart des CSV bruts)
pip install duckdb && python src/verif_duckdb.py
```
Relance : les deux scripts peuvent être relancés tels quels, les sorties sont écrasées (`mode overwrite`).
Si le pipeline plante, vérifier `evidence/logs/spark_run.txt`.
Résultat attendu : DC années 1980 = 519 femmes / 1583 personnages = 32,8 % (Spark et DuckDB).

## Résultats
La part de femmes parmi les nouveaux personnages passe d'environ 10-14 % (années 1940) à 31-34 % (années 2000).
DC : 29,1 % sur toute la période, Marvel : 24,6 %. Graphique : `resultats/pct_femmes_par_decennie.png`

Note : les heures dans evidence/logs/ sont en UTC (une heure de moins que l'heure de Paris sur les captures).
