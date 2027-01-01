#!/usr/bin/env bash
# Prepare les fichiers d'un environnement dans build/<env>/. N'execute rien sur Azure ni Databricks.
# Usage : setup/render.sh <dev|uat|prod> <compte_de_stockage> <application_id> <https://workspace> <email>
set -euo pipefail
[ $# -eq 5 ] || { sed -n 3p "$0"; exit 2; }
case "$1" in dev|uat|prod) ;; *) echo "environnement attendu : dev, uat ou prod" >&2; exit 2 ;; esac
root="$(cd "$(dirname "$0")/.." && pwd)"; out="$root/build/$1"
mkdir -p "$out/contracts"
fill() { sed -e "s|{env}|$1|g" -e "s|{account}|$2|g" -e "s|{identity}|$3|g" -e "s|{host}|$4|g" -e "s|{notify}|$5|g"; }
for f in azure.sh unity_catalog.sql ingestion_environment.yaml; do fill "$@" < "$root/setup/$f" > "$out/$f"; done
for f in "$root"/contracts/*.yaml; do sed "s|/Volumes/main_dev/|/Volumes/main_$1/|" "$f" > "$out/contracts/$(basename "$f")"; done
echo "$out"
