"""Etape 1 (Spark) : bronze CSV -> silver Parquet + quarantaine + rapport qualite."""

import json
import os
import time

from pyspark.sql import Window
from pyspark.sql import functions as F

from common import (
    CAUSE_COLS,
    DOUBLE_COLS,
    EXPECTED_COLS,
    INT_COLS,
    QUALITY,
    QUARANTINE,
    RAW,
    SILVER,
    banner,
    get_spark,
    s3a,
)

banner("01 bronze -> silver (PySpark)")
t_start = time.perf_counter()
spark = get_spark("tgv-bronze-to-silver")

# Lecture : tout en texte, le typage est fait colonne par colonne plus bas.
# multiLine est obligatoire : les colonnes de commentaires contiennent des retours a la ligne.
raw = (
    spark.read.option("header", True)
    .option("sep", ";")
    .option("multiLine", True)
    .option("quote", '"')
    .option("escape", '"')
    .csv(s3a(RAW))
)
missing = [c for c in EXPECTED_COLS if c not in raw.columns]
if missing:
    raise SystemExit(f"Colonnes absentes du fichier brut : {missing}")

raw = raw.cache()
n_raw = raw.count()
print(f"Lignes brutes lues : {n_raw}")


def to_int(c):
    return F.col(c).cast("double").cast("int").alias(c)


def clean_text(c):
    return F.upper(F.trim(F.col(c))).alias(c)


typed = raw.select(
    F.trim("date").alias("date_brute"),
    F.to_date(F.concat(F.trim("date"), F.lit("-01"))).alias("mois"),
    clean_text("service"),
    clean_text("gare_depart"),
    clean_text("gare_arrivee"),
    *[to_int(c) for c in INT_COLS],
    *[F.col(c).cast("double").alias(c) for c in DOUBLE_COLS + CAUSE_COLS],
)

# Regles de rejet. L'ordre fixe le motif retenu quand une ligne viole plusieurs regles.
gare_invalide = lambda c: F.col(c).isNull() | F.col(c).isin("", "0")  # noqa: E731
motif = (
    F.when(F.col("mois").isNull(), "date_invalide")
    .when(gare_invalide("gare_depart"), "gare_depart_invalide")
    .when(gare_invalide("gare_arrivee"), "gare_arrivee_invalide")
    .when(F.col("gare_depart") == F.col("gare_arrivee"), "depart_egal_arrivee")
    .when(F.col("nb_train_prevu").isNull() | (F.col("nb_train_prevu") <= 0), "aucun_train_prevu")
    .when(
        F.col("nb_annulation").isNull()
        | (F.col("nb_annulation") < 0)
        | (F.col("nb_annulation") > F.col("nb_train_prevu")),
        "annulations_incoherentes",
    )
    .when(
        F.col("nb_train_retard_arrivee").isNull() | (F.col("nb_train_retard_arrivee") < 0),
        "retards_absents",
    )
    .when(
        F.col("nb_train_retard_arrivee") > F.col("nb_train_prevu") - F.col("nb_annulation"),
        "retards_superieurs_aux_circulations",
    )
)
checked = typed.withColumn("motif_rejet", motif).cache()

quarantine = checked.filter(F.col("motif_rejet").isNotNull())
valid = checked.filter(F.col("motif_rejet").isNull()).drop("motif_rejet")

# Doublons sur la cle (mois, service, liaison) : on garde une seule ligne.
key = ["mois", "service", "gare_depart", "gare_arrivee"]
w = Window.partitionBy(*key).orderBy(
    F.col("nb_train_prevu").desc(),
    F.col("nb_train_retard_arrivee").desc(),
    F.col("nb_annulation").asc(),
)
ranked = valid.withColumn("_rn", F.row_number().over(w))
n_valid = valid.count()
dedup = ranked.filter("_rn = 1").drop("_rn")

somme_causes = sum(F.coalesce(F.col(c), F.lit(0.0)) for c in CAUSE_COLS)
silver = (
    dedup.withColumn("annee", F.year("mois"))
    .withColumn("nb_circulations", F.col("nb_train_prevu") - F.col("nb_annulation"))
    .withColumn("nb_a_l_heure", F.col("nb_circulations") - F.col("nb_train_retard_arrivee"))
    .withColumn(
        "regularite_pct",
        F.when(F.col("nb_circulations") > 0, 100 * F.col("nb_a_l_heure") / F.col("nb_circulations")),
    )
    .withColumn("somme_causes_pct", somme_causes)
    # Avertissements : la ligne reste en silver mais l'anomalie est tracee.
    .withColumn(
        "flag_causes_incoherentes",
        (F.col("nb_train_retard_arrivee") > 0) & ((somme_causes < 99) | (somme_causes > 101)),
    )
    .withColumn(
        "flag_retard15_duplique",
        F.col("retard_moyen_trains_retard_sup15") == F.col("retard_moyen_tous_trains_arrivee"),
    )
)

silver.write.mode("overwrite").parquet(s3a(SILVER))
quarantine.write.mode("overwrite").parquet(s3a(QUARANTINE))

silver_back = spark.read.parquet(s3a(SILVER))
n_silver = silver_back.count()
n_quarantine = quarantine.count()
n_doublons = n_valid - n_silver
assert n_silver + n_quarantine + n_doublons == n_raw, "Des lignes ont ete perdues"

rejets = {r["motif_rejet"]: r["count"] for r in quarantine.groupBy("motif_rejet").count().collect()}
flags = silver_back.agg(
    F.sum(F.col("flag_causes_incoherentes").cast("int")).alias("causes_incoherentes"),
    F.sum(F.col("flag_retard15_duplique").cast("int")).alias("retard15_duplique"),
    F.countDistinct("gare_depart").alias("gares_depart_distinctes"),
    F.countDistinct("gare_arrivee").alias("gares_arrivee_distinctes"),
    F.min("mois").alias("premier_mois"),
    F.max("mois").alias("dernier_mois"),
).first()

report = {
    "lignes_brutes": n_raw,
    "lignes_silver": n_silver,
    "lignes_quarantaine": n_quarantine,
    "doublons_supprimes": n_doublons,
    "rejets_par_motif": rejets,
    "avertissements": {
        "somme_des_causes_hors_99_101": flags["causes_incoherentes"],
        "retard_moyen_sup15_egal_retard_moyen_tous_trains": flags["retard15_duplique"],
    },
    "gares_depart_distinctes": flags["gares_depart_distinctes"],
    "gares_arrivee_distinctes": flags["gares_arrivee_distinctes"],
    "periode": [str(flags["premier_mois"]), str(flags["dernier_mois"])],
    "duree_s": round(time.perf_counter() - t_start, 2),
}
print(json.dumps(report, indent=2, ensure_ascii=False))

spark.createDataFrame([(json.dumps(report, ensure_ascii=False),)], ["rapport"]).coalesce(1).write.mode(
    "overwrite"
).text(s3a(QUALITY))
os.makedirs("results", exist_ok=True)
with open("results/rapport_qualite.json", "w", encoding="utf-8") as f:
    json.dump(report, f, indent=2, ensure_ascii=False)

print("\nExemples de lignes en quarantaine (un par motif) :")
ex = Window.partitionBy("motif_rejet").orderBy("date_brute")
(
    quarantine.withColumn("_rn", F.row_number().over(ex))
    .filter("_rn = 1")
    .select("motif_rejet", "date_brute", "service", "gare_depart", "gare_arrivee", "nb_train_prevu",
            "nb_annulation", "nb_train_retard_arrivee")
    .show(truncate=False)
)

print("Gares les plus rares (fautes de saisie possibles) :")
(
    silver_back.select(F.col("gare_depart").alias("gare"))
    .unionByName(silver_back.select(F.col("gare_arrivee").alias("gare")))
    .groupBy("gare").count().orderBy("count", "gare").show(15, truncate=False)
)

print(f"Silver ecrit : {s3a(SILVER)} ({n_silver} lignes)")
print(f"Quarantaine  : {s3a(QUARANTINE)} ({n_quarantine} lignes)")
print(f"Duree totale : {report['duree_s']} s")
spark.stop()
