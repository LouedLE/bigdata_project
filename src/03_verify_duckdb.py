"""Etape 3 : verification independante avec DuckDB.

DuckDB repart du CSV brut sur S3 (sans passer par le silver Spark), reapplique les memes
regles en SQL, recalcule le classement et le compare au gold produit par Spark.
"""

import os
import sys
import time

from common import CAUSE_COLS, GOLD_RANKING, MIN_CIRCULATIONS, RAW, banner, get_duckdb, s3

TOLERANCE = 1e-9

banner("03 verification independante (DuckDB)")
t_start = time.perf_counter()
con = get_duckdb()


def run(sql):
    """Execute une requete et lit tout le resultat (aucun resultat laisse ouvert)."""
    return con.execute(sql).fetchall()


def afficher(titre, sql):
    print(titre)
    cur = con.execute(sql)
    noms = [d[0] for d in cur.description]
    lignes = cur.fetchall()
    print(" | ".join(noms))
    for ligne in lignes:
        print(" | ".join(str(v) for v in ligne))


to_int = lambda c: f"TRY_CAST(trunc(TRY_CAST({c} AS DOUBLE)) AS INTEGER) AS {c}"  # noqa: E731
to_dbl = lambda c: f"TRY_CAST({c} AS DOUBLE) AS {c}"  # noqa: E731
ints = ["nb_train_prevu", "nb_annulation", "nb_train_retard_arrivee"]

run(f"""
CREATE OR REPLACE TABLE brut AS
SELECT * FROM read_csv('{s3(RAW)}', delim=';', header=true, quote='"', escape='"',
                       all_varchar=true, max_line_size=10000000)
""")
n_brut = run("SELECT count(*) FROM brut")[0][0]

run(f"""
CREATE OR REPLACE TABLE typee AS
SELECT TRY_CAST(trim("date") || '-01' AS DATE) AS mois,
       upper(trim(service)) AS service,
       upper(trim(gare_depart)) AS gare_depart,
       upper(trim(gare_arrivee)) AS gare_arrivee,
       {", ".join(to_int(c) for c in ints)},
       {to_dbl("retard_moyen_tous_trains_arrivee")},
       {", ".join(to_dbl(c) for c in CAUSE_COLS)}
FROM brut
""")

run("""
CREATE OR REPLACE TABLE propre AS
SELECT * FROM typee
WHERE mois IS NOT NULL
  AND coalesce(gare_depart, '') NOT IN ('', '0')
  AND coalesce(gare_arrivee, '') NOT IN ('', '0')
  AND gare_depart <> gare_arrivee
  AND nb_train_prevu > 0
  AND nb_annulation BETWEEN 0 AND nb_train_prevu
  AND nb_train_retard_arrivee >= 0
  AND nb_train_retard_arrivee <= nb_train_prevu - nb_annulation
QUALIFY row_number() OVER (
    PARTITION BY mois, service, gare_depart, gare_arrivee
    ORDER BY nb_train_prevu DESC, nb_train_retard_arrivee DESC, nb_annulation ASC) = 1
""")
n_propre = run("SELECT count(*) FROM propre")[0][0]

run(f"""
CREATE OR REPLACE TABLE classement_duckdb AS
WITH bornes AS (SELECT max(mois) AS fin, max(mois) - INTERVAL 11 MONTH AS debut FROM propre),
agg AS (
  SELECT service, gare_depart, gare_arrivee,
         sum(nb_train_prevu - nb_annulation) AS circulations,
         sum(nb_train_retard_arrivee) AS trains_en_retard
  FROM propre, bornes
  WHERE mois BETWEEN bornes.debut AND bornes.fin
  GROUP BY ALL
)
SELECT *, 100 * (1 - trains_en_retard / circulations) AS regularite_pct,
       row_number() OVER (ORDER BY 100 * (1 - trains_en_retard / circulations) ASC,
                          circulations DESC, gare_depart, gare_arrivee) AS rang
FROM agg WHERE circulations >= {MIN_CIRCULATIONS}
""")

run(f"""
CREATE OR REPLACE TABLE classement_spark AS
SELECT service, gare_depart, gare_arrivee, circulations, trains_en_retard, regularite_pct, rang
FROM read_parquet('{s3(GOLD_RANKING)}/*.parquet')
""")

comparaison = run(f"""
SELECT
  (SELECT count(*) FROM classement_duckdb) AS liaisons_duckdb,
  (SELECT count(*) FROM classement_spark) AS liaisons_spark,
  count(*) FILTER (WHERE d.gare_depart IS NULL OR s.gare_depart IS NULL) AS liaisons_non_appariees,
  count(*) FILTER (WHERE d.circulations <> s.circulations
                      OR d.trains_en_retard <> s.trains_en_retard) AS ecarts_comptages,
  coalesce(max(abs(d.regularite_pct - s.regularite_pct)), 0) AS ecart_max_regularite,
  count(*) FILTER (WHERE d.rang <> s.rang) AS ecarts_rang
FROM classement_duckdb d
FULL OUTER JOIN classement_spark s USING (service, gare_depart, gare_arrivee)
""")[0]
cols = ["liaisons_duckdb", "liaisons_spark", "liaisons_non_appariees", "ecarts_comptages",
        "ecart_max_regularite", "ecarts_rang"]
res = dict(zip(cols, comparaison))

print(f"Lignes brutes lues par DuckDB : {n_brut}")
print(f"Lignes retenues apres regles : {n_propre}")
for k, v in res.items():
    print(f"{k:>24} : {v}")

for table, nom in [("classement_duckdb", "DuckDB"), ("classement_spark", "Spark (gold)")]:
    afficher(f"\nTop 5 selon {nom} :",
             f"""SELECT rang, gare_depart, gare_arrivee, circulations, round(regularite_pct, 4) AS regularite_pct
                 FROM {table} ORDER BY rang LIMIT 5""")

ok = (
    res["liaisons_duckdb"] == res["liaisons_spark"]
    and res["liaisons_non_appariees"] == 0
    and res["ecarts_comptages"] == 0
    and res["ecart_max_regularite"] <= TOLERANCE
    and res["ecarts_rang"] == 0
)
verdict = "VERIFICATION OK" if ok else "VERIFICATION ECHOUEE"
print(f"\n{verdict} | duree {round(time.perf_counter() - t_start, 2)} s")

os.makedirs("results", exist_ok=True)
with open("results/verification.txt", "w", encoding="utf-8") as f:
    f.write(f"lignes_brutes_duckdb={n_brut}\nlignes_retenues_duckdb={n_propre}\n")
    for k, v in res.items():
        f.write(f"{k}={v}\n")
    f.write(f"verdict={verdict}\n")

sys.exit(0 if ok else 1)
