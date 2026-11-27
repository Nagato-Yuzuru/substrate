#!/usr/bin/env bash
# Usage: hack/diag3945/run.sh NAME [driver flags...]
# Runs one scenario and summarizes it. Raw data goes to OUT_DIR.
set -o errexit -o nounset -o pipefail

ROOT="$(git rev-parse --show-toplevel)"
HERE="${ROOT}/hack/diag3945"
name="$1"; shift
out="${OUT_DIR:-${TMPDIR:-/tmp}/diag3945}/${name}"
mkdir -p "${out}"

since="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
(cd "${ROOT}" && go run ./hack/diag3945 "$@") > "${out}/rpc.csv" 2> "${out}/driver.err"

: > "${out}/ateapi.log"
for pod in $(kubectl -n ate-system get pods -o name | grep api-server); do
  kubectl -n ate-system logs "${pod}" -c ate-api-server --since-time="${since}" >> "${out}/ateapi.log"
done

echo "== ${name}: delete attempts by code"
awk -F, 'NR>1 && ($4=="delete" || $4=="delete-short" || $4=="delete-retry") {print $4, $5}' "${out}/rpc.csv" | sort | uniq -c
echo "== ${name}: lease conflicts"
python3 "${HERE}/holders.py" < "${out}/ateapi.log"
echo "raw data: ${out}"
