"""Configuration partagee par les scripts du pipeline (chemins S3, Spark, DuckDB)."""

import os
import socket
from datetime import datetime

BUCKET = os.environ.get("LAB_BUCKET_NAME") or os.environ.get("KUBERNETES_NAMESPACE", "local")
PREFIX = os.environ.get("PROJECT_PREFIX", "projet-tgv")

# Mode local (tests hors Onyxia) : PROJECT_LOCAL_ROOT=/chemin remplace S3 par un dossier.
LOCAL_ROOT = os.environ.get("PROJECT_LOCAL_ROOT")
if LOCAL_ROOT:
    BASE_S3A = BASE_S3 = os.path.abspath(LOCAL_ROOT)
else:
    BASE_S3A = f"s3a://{BUCKET}/{PREFIX}"
    BASE_S3 = f"s3://{BUCKET}/{PREFIX}"

RAW_NAME = "regularite_mensuelle_tgv_liaisons.csv"
RAW = f"bronze/{RAW_NAME}"
SILVER = "silver/liaisons_mensuelles"
QUARANTINE = "silver/quarantaine"
QUALITY = "silver/rapport_qualite"
GOLD_RANKING = "gold/classement_liaisons"
GOLD_YEARLY = "gold/regularite_annuelle"

# Seuil minimal de circulations sur 12 mois pour qu'une liaison soit classee
MIN_CIRCULATIONS = 500

INT_COLS = [
    "duree_moyenne",
    "nb_train_prevu",
    "nb_annulation",
    "nb_train_depart_retard",
    "nb_train_retard_arrivee",
    "nb_train_retard_sup_15",
    "nb_train_retard_sup_30",
    "nb_train_retard_sup_60",
]
DOUBLE_COLS = [
    "retard_moyen_depart",
    "retard_moyen_tous_trains_depart",
    "retard_moyen_arrivee",
    "retard_moyen_tous_trains_arrivee",
    "retard_moyen_trains_retard_sup15",
]
CAUSE_COLS = [
    "prct_cause_externe",
    "prct_cause_infra",
    "prct_cause_gestion_trafic",
    "prct_cause_materiel_roulant",
    "prct_cause_gestion_gare",
    "prct_cause_prise_en_charge_voyageurs",
]
TEXT_COLS = ["date", "service", "gare_depart", "gare_arrivee"]
EXPECTED_COLS = TEXT_COLS + INT_COLS + DOUBLE_COLS + CAUSE_COLS


def s3a(path):
    return f"{BASE_S3A}/{path}"


def s3(path):
    return f"{BASE_S3}/{path}"


def banner(step):
    """Entete affiche en debut de script : sert de trace d'execution horodatee."""
    now = datetime.now().astimezone().strftime("%Y-%m-%d %H:%M:%S %Z")
    line = "=" * 78
    print(line)
    print(f"{step}")
    print(f"date      : {now}")
    print(f"namespace : {os.environ.get('KUBERNETES_NAMESPACE', '?')}")
    print(f"pod       : {socket.gethostname()}")
    print(f"bucket    : s3://{BUCKET}/{PREFIX}/")
    print(line, flush=True)


def get_spark(app_name):
    from pyspark.sql import SparkSession

    if LOCAL_ROOT:
        spark = (SparkSession.builder.appName(app_name).master("local[*]")
                 .config("spark.sql.ansi.enabled", "false")
                 .config("spark.sql.shuffle.partitions", "8").getOrCreate())
        spark.sparkContext.setLogLevel("ERROR")
        return spark

    endpoint = os.environ["AWS_S3_ENDPOINT"]
    if not endpoint.startswith("http"):
        endpoint = f"https://{endpoint}"

    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("SPARK_MASTER", "local[*]"))
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.access.key", os.environ["AWS_ACCESS_KEY_ID"])
        .config("spark.hadoop.fs.s3a.secret.key", os.environ["AWS_SECRET_ACCESS_KEY"])
        .config("spark.hadoop.fs.s3a.session.token", os.environ.get("AWS_SESSION_TOKEN", ""))
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.TemporaryAWSCredentialsProvider",
        )
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        # Les valeurs non numeriques doivent devenir NULL et partir en quarantaine,
        # pas faire planter le job (ANSI est active par defaut depuis Spark 4).
        .config("spark.sql.ansi.enabled", "false")
        .config("spark.sql.shuffle.partitions", "8")
    )
    packages = os.environ.get("SPARK_PACKAGES")
    if packages:
        builder = builder.config("spark.jars.packages", packages)
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    print(f"Spark {spark.version} | master={spark.sparkContext.master}", flush=True)
    return spark


def get_duckdb():
    import duckdb

    con = duckdb.connect()
    if LOCAL_ROOT:
        return con
    con.execute("INSTALL httpfs")
    con.execute("LOAD httpfs")
    endpoint = os.environ["AWS_S3_ENDPOINT"].replace("https://", "").replace("http://", "")
    params = {
        "KEY_ID": os.environ["AWS_ACCESS_KEY_ID"],
        "SECRET": os.environ["AWS_SECRET_ACCESS_KEY"],
        "SESSION_TOKEN": os.environ.get("AWS_SESSION_TOKEN", ""),
        "ENDPOINT": endpoint,
        "REGION": os.environ.get("AWS_DEFAULT_REGION", "us-east-1"),
    }
    opts = ", ".join(f"{k} '{v}'" for k, v in params.items())
    con.execute(f"CREATE OR REPLACE SECRET s3_projet (TYPE s3, {opts}, URL_STYLE 'path')")
    print(f"DuckDB {duckdb.__version__}", flush=True)
    return con
