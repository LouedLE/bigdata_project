"""Etape 4 : mesures pour justifier le choix des moteurs.

Compare, sur les memes donnees et la meme requete d'agregation :
  - Spark sur le CSV brut, Spark sur le silver Parquet
  - DuckDB sur le CSV brut, DuckDB sur le silver Parquet
Chaque mesure est repetee N fois, la premiere execution (a froid) est gardee a part.
"""

import csv
import os
import statistics
import time

from common import RAW, SILVER, banner, get_duckdb, get_spark, s3, s3a

N = int(os.environ.get("BENCH_RUNS", "5"))
banner(f"04 benchmark Spark vs DuckDB ({N} executions par cas)")

AGG_SQL = """
SELECT gare_depart, gare_arrivee,
       sum(nb_train_prevu - nb_annulation) AS circulations,
       sum(nb_train_retard_arrivee) AS trains_en_retard
FROM {src}
GROUP BY gare_depart, gare_arrivee
ORDER BY trains_en_retard DESC
"""
CSV_COLS = """TRY_CAST(nb_train_prevu AS DOUBLE) AS nb_train_prevu,
              TRY_CAST(nb_annulation AS DOUBLE) AS nb_annulation,
              TRY_CAST(nb_train_retard_arrivee AS DOUBLE) AS nb_train_retard_arrivee,
              gare_depart, gare_arrivee"""

resultats = []


def mesure(moteur, format_, fn):
    temps = []
    for _ in range(N + 1):
        t0 = time.perf_counter()
        fn()
        temps.append(time.perf_counter() - t0)
    froid, chauds = temps[0], temps[1:]
    ligne = {
        "moteur": moteur,
        "format": format_,
        "froid_s": round(froid, 3),
        "mediane_s": round(statistics.median(chauds), 3),
        "min_s": round(min(chauds), 3),
        "max_s": round(max(chauds), 3),
    }
    resultats.append(ligne)
    print(ligne, flush=True)


# Spark : le demarrage de la session est mesure a part, c'est un cout fixe reel.
t0 = time.perf_counter()
spark = get_spark("tgv-benchmark")
demarrage_spark = round(time.perf_counter() - t0, 3)
print(f"Demarrage de la session Spark : {demarrage_spark} s")


def spark_csv():
    df = (spark.read.option("header", True).option("sep", ";").option("multiLine", True)
          .option("quote", '"').option("escape", '"').csv(s3a(RAW)))
    df.createOrReplaceTempView("brut")
    spark.sql(f"SELECT {CSV_COLS} FROM brut").createOrReplaceTempView("brut_type")
    spark.sql(AGG_SQL.format(src="brut_type")).collect()


def spark_parquet():
    spark.read.parquet(s3a(SILVER)).createOrReplaceTempView("silver")
    spark.sql(AGG_SQL.format(src="silver")).collect()


mesure("spark", "csv", spark_csv)
mesure("spark", "parquet", spark_parquet)
spark.stop()

t0 = time.perf_counter()
con = get_duckdb()
demarrage_duckdb = round(time.perf_counter() - t0, 3)
print(f"Demarrage DuckDB (connexion + secret S3) : {demarrage_duckdb} s")

csv_src = (f"(SELECT {CSV_COLS} FROM read_csv('{s3(RAW)}', delim=';', header=true, quote='\"', "
           f"escape='\"', all_varchar=true, max_line_size=10000000))")
parquet_src = f"read_parquet('{s3(SILVER)}/*.parquet')"
mesure("duckdb", "csv", lambda: con.execute(AGG_SQL.format(src=csv_src)).fetchall())
mesure("duckdb", "parquet", lambda: con.execute(AGG_SQL.format(src=parquet_src)).fetchall())

os.makedirs("results", exist_ok=True)
with open("results/benchmark.csv", "w", newline="", encoding="utf-8") as f:
    writer = csv.DictWriter(f, fieldnames=list(resultats[0].keys()), delimiter=";")
    writer.writeheader()
    writer.writerows(resultats)
    f.write(f"# demarrage_spark_s={demarrage_spark};demarrage_duckdb_s={demarrage_duckdb}\n")

print("\nResume (mediane des executions a chaud) :")
for r in resultats:
    print(f"  {r['moteur']:<7} {r['format']:<8} {r['mediane_s']:>8} s   (a froid {r['froid_s']} s)")
print("Resultats : results/benchmark.csv")
