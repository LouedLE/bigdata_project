#!/usr/bin/env bash
# Etape 0 : depot des donnees brutes sur S3 (couche bronze).
# Usage : bash src/00_ingest.sh            -> utilise data/raw/ si le fichier existe
#         bash src/00_ingest.sh --download -> retelecharge depuis l'API SNCF
set -euo pipefail

cd "$(dirname "$0")/.."

BUCKET="${LAB_BUCKET_NAME:-$KUBERNETES_NAMESPACE}"
PREFIX="${PROJECT_PREFIX:-projet-tgv}"
PROFILE="${AWS_PROFILE:-default}"
URL="https://ressources.data.sncf.com/api/explore/v2.1/catalog/datasets/regularite-mensuelle-tgv-aqst/exports/csv?delimiter=%3B"
RAW_DIR="data/raw"
RAW_FILE="$RAW_DIR/regularite_mensuelle_tgv_liaisons.csv"
DEST="s3://$BUCKET/$PREFIX/bronze/regularite_mensuelle_tgv_liaisons.csv"

echo "=============================================================================="
echo "00 ingestion -> bronze"
echo "date      : $(date '+%Y-%m-%d %H:%M:%S %Z')"
echo "namespace : ${KUBERNETES_NAMESPACE:-?}"
echo "pod       : $(hostname)"
echo "=============================================================================="

mkdir -p "$RAW_DIR"
if [[ "${1:-}" == "--download" || ! -s "$RAW_FILE" ]]; then
  echo "Telechargement : $URL"
  curl -fsSL "$URL" -o "$RAW_FILE"
  {
    echo "url=$URL"
    echo "download_date=$(date -u '+%Y-%m-%dT%H:%M:%SZ')"
    echo "size_bytes=$(stat -c %s "$RAW_FILE")"
    echo "sha256=$(sha256sum "$RAW_FILE" | cut -d' ' -f1)"
  } > "$RAW_DIR/DOWNLOAD_INFO.txt"
else
  echo "Fichier local reutilise : $RAW_FILE"
fi

SIZE=$(stat -c %s "$RAW_FILE")
echo "Taille brute : $SIZE octets ($(awk "BEGIN{printf \"%.2f\", $SIZE/1000000}") Mo)"
echo "Lignes physiques (en-tete et retours a la ligne dans les commentaires inclus) : $(wc -l < "$RAW_FILE")"
echo "sha256 : $(sha256sum "$RAW_FILE" | cut -d' ' -f1)"
echo "En-tete : $(head -1 "$RAW_FILE")"

if (( SIZE < 1000000 || SIZE > 5000000 )); then
  echo "ERREUR : la taille sort de l'intervalle 1 Mo - 5 Mo impose par le sujet" >&2
  exit 1
fi

aws s3 --profile "$PROFILE" cp "$RAW_FILE" "$DEST"
echo "Contenu de s3://$BUCKET/$PREFIX/ :"
aws s3 --profile "$PROFILE" ls "s3://$BUCKET/$PREFIX/" --recursive --human-readable
