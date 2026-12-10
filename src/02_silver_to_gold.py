"""Etape 2 (Spark) : silver -> gold.

gold/classement_liaisons : regularite par liaison sur les 12 derniers mois disponibles,
                           cause de retard dominante, rang (1 = liaison la moins reguliere).
gold/regularite_annuelle : regularite annuelle ponderee + moyenne naive des liaisons.
"""

import csv
import os
import time

from pyspark.sql import Window
from pyspark.sql import functions as F

from common import CAUSE_COLS, GOLD_RANKING, GOLD_YEARLY, MIN_CIRCULATIONS, SILVER, banner, get_spark, s3a

LIBELLES = {
    "prct_cause_externe": "causes externes (meteo, obstacles, malveillance)",
    "prct_cause_infra": "infrastructure",
    "prct_cause_gestion_trafic": "gestion du trafic",
    "prct_cause_materiel_roulant": "materiel roulant",
    "prct_cause_gestion_gare": "gestion en gare et reutilisation du materiel",
    "prct_cause_prise_en_charge_voyageurs": "prise en charge des voyageurs",
}

banner("02 silver -> gold (PySpark)")
t_start = time.perf_counter()
spark = get_spark("tgv-silver-to-gold")
silver = spark.read.parquet(s3a(SILVER)).cache()

dernier_mois = silver.agg(F.max("mois")).first()[0]
premier_mois = silver.select(F.add_months(F.lit(dernier_mois), -11)).first()[0]
print(f"Periode analysee : {premier_mois} -> {dernier_mois}")

periode = silver.filter((F.col("mois") >= F.lit(premier_mois)) & (F.col("mois") <= F.lit(dernier_mois)))

# Poids des causes : nombre de trains en retard, seulement si la repartition est renseignee.
periode = periode.withColumn(
    "poids_causes",
    F.when(F.col("prct_cause_externe").isNotNull(), F.col("nb_train_retard_arrivee")).otherwise(0),
)

aggs = [
    F.countDistinct("mois").alias("nb_mois"),
    F.sum("nb_train_prevu").alias("trains_prevus"),
    F.sum("nb_annulation").alias("annulations"),
    F.sum("nb_circulations").alias("circulations"),
    F.sum("nb_train_retard_arrivee").alias("trains_en_retard"),
    F.sum("nb_train_retard_sup_60").alias("trains_retard_sup_60"),
    (F.sum(F.col("retard_moyen_tous_trains_arrivee") * F.col("nb_circulations")) / F.sum("nb_circulations"))
    .alias("retard_moyen_arrivee_min"),
]
for c in CAUSE_COLS:
    aggs.append(
        (F.sum(F.coalesce(F.col(c), F.lit(0.0)) * F.col("poids_causes")) / F.sum("poids_causes"))
        .alias(c.replace("prct_cause_", "part_"))
    )

parts = [c.replace("prct_cause_", "part_") for c in CAUSE_COLS]
max_part = F.greatest(*[F.col(p) for p in parts])
cause_dominante = F.lit(None).cast("string")
for c, p in reversed(list(zip(CAUSE_COLS, parts))):
    cause_dominante = F.when(F.col(p) == max_part, F.lit(LIBELLES[c])).otherwise(cause_dominante)

w_rang = Window.orderBy(F.col("regularite_pct").asc(), F.col("circulations").desc(),
                        F.col("gare_depart"), F.col("gare_arrivee"))

classement = (
    periode.groupBy("service", "gare_depart", "gare_arrivee")
    .agg(*aggs)
    .filter(F.col("circulations") >= MIN_CIRCULATIONS)
    .withColumn("regularite_pct", 100 * (1 - F.col("trains_en_retard") / F.col("circulations")))
    .withColumn("cause_dominante", cause_dominante)
    .withColumn("rang", F.row_number().over(w_rang))
    .withColumn("periode_debut", F.lit(premier_mois))
    .withColumn("periode_fin", F.lit(dernier_mois))
    .orderBy("rang")
)
classement.coalesce(1).write.mode("overwrite").parquet(s3a(GOLD_RANKING))

par_liaison = silver.groupBy("annee", "service", "gare_depart", "gare_arrivee").agg(
    F.sum("nb_circulations").alias("c"), F.sum("nb_train_retard_arrivee").alias("r")
)
annuel = (
    par_liaison.groupBy("annee")
    .agg(
        F.count("*").alias("nb_liaisons"),
        F.sum("c").alias("circulations"),
        F.sum("r").alias("trains_en_retard"),
        (100 * (1 - F.sum("r") / F.sum("c"))).alias("regularite_ponderee_pct"),
        F.avg(100 * (1 - F.col("r") / F.col("c"))).alias("moyenne_naive_liaisons_pct"),
    )
    .orderBy("annee")
)
annuel.coalesce(1).write.mode("overwrite").parquet(s3a(GOLD_YEARLY))

gold = spark.read.parquet(s3a(GOLD_RANKING)).orderBy("rang")
print(f"Liaisons classees (>= {MIN_CIRCULATIONS} circulations) : {gold.count()}")
print("\n10 liaisons les moins regulieres :")
gold.select("rang", "gare_depart", "gare_arrivee", "circulations",
            F.round("regularite_pct", 2).alias("regularite_pct"),
            F.round("retard_moyen_arrivee_min", 1).alias("retard_moyen_min"),
            "cause_dominante").show(10, truncate=False)
print("10 liaisons les plus regulieres :")
gold.orderBy(F.col("rang").desc()).select(
    "rang", "gare_depart", "gare_arrivee", "circulations",
    F.round("regularite_pct", 2).alias("regularite_pct"), "cause_dominante").show(10, truncate=False)
print("Repartition des causes dominantes :")
gold.groupBy("cause_dominante").count().orderBy(F.desc("count")).show(truncate=False)
print("Regularite annuelle :")
spark.read.parquet(s3a(GOLD_YEARLY)).orderBy("annee").show(20, truncate=False)

os.makedirs("results", exist_ok=True)
for path, df in [("results/classement_liaisons.csv", gold),
                 ("results/regularite_annuelle.csv", spark.read.parquet(s3a(GOLD_YEARLY)).orderBy("annee"))]:
    rows = df.collect()
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f, delimiter=";")
        writer.writerow(df.columns)
        writer.writerows([[r[c] for c in df.columns] for r in rows])
    print(f"Export local : {path} ({len(rows)} lignes)")

print(f"Gold ecrit : {s3a(GOLD_RANKING)} et {s3a(GOLD_YEARLY)}")
print(f"Duree totale : {round(time.perf_counter() - t_start, 2)} s")
spark.stop()
