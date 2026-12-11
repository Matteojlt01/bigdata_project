# Graphique du resultat final : % de personnages feminins par decennie, DC vs Marvel
# Lit directement la sortie Spark (Parquet) sur S3
import os, sys
import duckdb
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

SRC = sys.argv[1] if len(sys.argv) > 1 else f"s3://{os.environ.get('BUCKET', 'user-m-jouault-ece')}/bigdata_project/processed"

con = duckdb.connect()
if SRC.startswith("s3://"):
    con.execute("INSTALL httpfs; LOAD httpfs;")
    e = os.environ
    con.execute(f"""CREATE SECRET (TYPE s3,
        KEY_ID '{e["AWS_ACCESS_KEY_ID"]}', SECRET '{e["AWS_SECRET_ACCESS_KEY"]}',
        SESSION_TOKEN '{e.get("AWS_SESSION_TOKEN", "")}', REGION '{e.get("AWS_DEFAULT_REGION", "us-east-1")}',
        ENDPOINT '{e["AWS_S3_ENDPOINT"]}', URL_STYLE 'path')""")

df = con.execute(f"""
    SELECT publisher, decade, n, pct_female
    FROM read_parquet('{SRC}/female_share_by_decade/*.parquet')
    ORDER BY publisher, decade
""").df()
print(df)

fig, ax = plt.subplots(figsize=(7, 3.8))
for editeur, couleur in [("DC", "#1f77b4"), ("Marvel", "#d62728")]:
    d = df[df["publisher"] == editeur]
    ax.plot(d["decade"], d["pct_female"], marker="o", color=couleur, label=editeur)
ax.set_xticks(sorted(df["decade"].unique()))
ax.set_xticklabels([f"{d}s" for d in sorted(df["decade"].unique())])
ax.set_ylim(0, 40)
ax.set_ylabel("% de personnages féminins")
ax.set_xlabel("Décennie de première apparition")
ax.set_title("Part des femmes parmi les nouveaux personnages (hors sexe inconnu)")
ax.grid(alpha=0.3)
ax.legend()
fig.text(0.01, 0.01, "Source : FiveThirtyEight comic-characters (CC BY 4.0) - 2010s incomplètes (données jusqu'en 2013)",
         fontsize=7, color="gray")
fig.tight_layout(rect=(0, 0.03, 1, 1))

os.makedirs("resultats", exist_ok=True)
fig.savefig("resultats/pct_femmes_par_decennie.png", dpi=200)
print("Graphique enregistre : resultats/pct_femmes_par_decennie.png")
