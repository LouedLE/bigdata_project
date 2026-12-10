# Preuves d'execution

Chaque capture montre le namespace `user-l-lebeldepenguilly-ece` et la date/heure.

| Fichier | Contenu |
|---|---|
| 01_s3_bronze.png | Bucket S3 : fichier brut dans `projet-tgv/bronze/` |
| 02_run_00_ingest.png | Trace de `src/00_ingest.sh` (taille, sha256, upload S3) |
| 03_run_01_silver.png | Trace Spark bronze -> silver et rapport qualite |
| 04_spark_ui.png | Spark UI pendant l'etape 01 |
| 05_run_02_gold.png | Trace Spark silver -> gold et top 10 |
| 06_run_03_verify.png | Verification DuckDB : VERIFICATION OK |
| 07_run_04_benchmark.png | Mesures Spark vs DuckDB, CSV vs Parquet |
| 08_s3_silver_gold.png | Bucket S3 : `silver/` et `gold/` |
