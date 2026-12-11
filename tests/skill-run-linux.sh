#!/bin/sh
# Run in a plain Unix shell, normally a Linux workspace with skill-run on PATH.
# Arguments: shared fixture archive and the SHA-256 printed by stage_fixture.
set -eu
if [ "$#" -ne 2 ]; then
    printf '%s\n' 'usage: sh tests/skill-run-linux.sh BUNDLE SHA256' >&2
    exit 2
fi
runner=$(command -v skill-run)
digest=$2
[ "$("$runner" --protocol-version)" = 'rusty-bot-skill-run/2' ]
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
cp "$1" "$work/fixture.rbsk"
cd "$work"
awk 'BEGIN { for (i = 1; i <= 48000; i++) print "keep,cedar\nskip,cedar"; }' > source.csv
grep '^keep,' source.csv > filtered.csv
[ "$(wc -c < filtered.csv | tr -d ' ')" = 528000 ]
invoke() {
    "$runner" run --bundle fixture.rbsk --digest "$digest" --entry scripts/run.mjs \
        --input source=filtered.csv --output copy="$1" --output report="$2" --input-json "$3"
}
invoke copy.csv report.json 'null' > result.json
cmp filtered.csv copy.csv
[ "$(wc -c < result.json)" -lt 512 ]
grep -F '"rows":48000' result.json >/dev/null
grep -F '"path":"copy.csv"' result.json >/dev/null
grep -F '"path":"report.json"' result.json >/dev/null
grep -F '"label":"portable"' report.json >/dev/null
grep -F '"bytes":528000' report.json >/dev/null
# Short input for negative cases: fail after the script has closed both outputs.
printf 'keep,cedar\n' > filtered.csv
for reason in import escape loop; do
    if invoke denied.csv denied.json "{\"fail\":\"$reason\"}" > denied.stdout 2> denied.stderr; then
        printf 'unexpected success: %s\n' "$reason" >&2
        exit 1
    fi
    [ ! -e denied.csv ] && [ ! -e denied.json ] && [ ! -s denied.stdout ]
    grep -F 'skill-run:' denied.stderr >/dev/null
done
printf '%s\n' "$(uname -s) skill-run pipeline passed: 48000 rows, 528000 bytes, nested static and dynamic imports; denied imports and timeout left no output."
