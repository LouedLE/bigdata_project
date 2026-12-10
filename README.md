# Régularité des liaisons TGV : quelles liaisons sont les moins régulières, et pourquoi ?

## Auteurs
- LE BEL DE PENGUILLY Louis-Edouard
- VANDER GUCHT Pierre

ECE ING4, Framework Big Data, groupe 5.

## Prérequis
- Un service Onyxia `vscode-pyspark` (image `inseefrlab/onyxia-vscode-pyspark`, Spark 4.x, Python 3.13) avec les identifiants S3 temporaires injectés (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`, `AWS_S3_ENDPOINT`).
- Le CLI `aws` configuré avec le profil `default` (fourni par Onyxia).
- `duckdb` pour Python : `pip install -r requirements.txt`.

## Dataset
- Nom : Régularité mensuelle TGV par liaisons (AQST), SNCF Voyageurs
- URL : https://ressources.data.sncf.com/explore/dataset/regularite-mensuelle-tgv-aqst/ (miroir : https://www.data.gouv.fr/datasets/regularite-mensuelle-tgv-par-liaisons)
- Licence : ODbL
- Date de téléchargement : voir `data/raw/DOWNLOAD_INFO.txt`
- Taille : voir `data/raw/DOWNLOAD_INFO.txt` (entre 1 et 5 Mo, contrôlé par `src/00_ingest.sh`)
- Copie figée du fichier brut : `data/raw/regularite_mensuelle_tgv_liaisons.csv`

## Problématique
Sur les 12 derniers mois publiés, quelles liaisons TGV ont la régularité à l'arrivée la plus faible ? Pour chacune, quelle famille de causes explique la majorité des retards ? Le classement est pondéré par le nombre de circulations et vérifié par un second moteur indépendant.

## Chemins S3
Bucket : `s3://user-l-lebeldepenguilly-ece/`

| Couche | Préfixe |
|---|---|
| Brut (bronze) | `projet-tgv/bronze/regularite_mensuelle_tgv_liaisons.csv` |
| Silver | `projet-tgv/silver/liaisons_mensuelles/` (Parquet) |
| Quarantaine | `projet-tgv/silver/quarantaine/` (Parquet) |
| Rapport qualité | `projet-tgv/silver/rapport_qualite/` |
| Gold | `projet-tgv/gold/classement_liaisons/`, `projet-tgv/gold/regularite_annuelle/` (Parquet) |

## Reproduction
```bash
cd /home/onyxia/work
git clone https://github.com/<compte>/bigdata_project.git
cd bigdata_project
pip install -r requirements.txt
export LAB_BUCKET_NAME="$KUBERNETES_NAMESPACE"   # bucket Onyxia de l'utilisateur

bash src/run_all.sh          # pipeline complet, journaux dans logs/
```
Étape par étape :
```bash
bash src/00_ingest.sh                 # bronze : copie data/raw/ vers S3 (--download pour retélécharger)
python3 src/01_bronze_to_silver.py    # Spark : typage, quarantaine, dédoublonnage, rapport qualité
python3 src/02_silver_to_gold.py      # Spark : classement des liaisons et régularité annuelle
python3 src/03_verify_duckdb.py       # DuckDB : recalcul indépendant depuis le CSV brut, code retour 0 si OK
python3 src/04_benchmark.py           # mesures Spark vs DuckDB, CSV vs Parquet
```
Relance : chaque étape écrit en mode `overwrite`, une relance donne le même résultat. Si les identifiants S3 ont expiré (erreur 403), redémarrer le service Onyxia puis relancer l'étape en échec. Le préfixe se change avec `PROJECT_PREFIX`.

Sorties locales versionnées : `results/` (rapport qualité, classement, vérification, benchmark).
