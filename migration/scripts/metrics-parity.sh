#!/usr/bin/env bash
# Compare sorted or unsorted "name type" inventories from two /metrics scrapes.
set -euo pipefail
root=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/../.." && pwd)
if [[ $# != 2 ]]; then
    printf 'usage: %s GO_METRIC_FAMILIES RUST_METRIC_FAMILIES\n' "$0" >&2
    exit 2
fi
export LC_ALL=C
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
missing_list="$root/migration/approved-go-only-metrics.txt"
extra_list="$root/migration/approved-rust-only-metrics.txt"

inventory() {
    awk '
        NF != 2 || $1 !~ /^[A-Za-z_:][A-Za-z0-9_:]*$/ || $2 !~ /^(counter|gauge|histogram|gaugehistogram|summary|untyped|info|stateset|unknown)$/ {
            print FILENAME ":" FNR ": invalid metric family" > "/dev/stderr"
            exit 1
        }
        seen[$1]++ {
            print FILENAME ":" FNR ": duplicate metric family " $1 > "/dev/stderr"
            exit 1
        }
        {print $1, $2}
        END {if (NR == 0) exit 1}
    ' "$1" | sort
}
# An approval list holds comments, blank lines and one metric name per line,
# or one exact "name type" pair when the second argument is 1.
approval_list() {
    awk -v pair="$2" '
        /^#/ || !NF {next}
        NF != (pair ? 2 : 1) || $1 !~ /^[A-Za-z_:][A-Za-z0-9_:]*$/ ||
            (pair && $2 !~ /^(counter|gauge|histogram|gaugehistogram|summary|untyped|info|stateset|unknown)$/) {
            print FILENAME ":" FNR ": invalid approval entry" > "/dev/stderr"
            exit 1
        }
    ' "$1" || exit 1
}
inventory "$1" > "$work/go"
inventory "$2" > "$work/rust"
approval_list "$missing_list" 0
approval_list "$extra_list" 1
comm -23 "$work/go" "$work/rust" > "$work/go-only"
comm -13 "$work/go" "$work/rust" > "$work/extra"
# FILENAME, not NR == FNR, decides which file is the approval list: an empty
# list must approve nothing rather than every line of the second file.
awk 'FILENAME == ARGV[1] { if ($0 !~ /^#/) approved[$1] = 1; next } !($1 in approved)' \
    "$missing_list" "$work/go-only" > "$work/unapproved"
awk 'FILENAME == ARGV[1] { if ($0 !~ /^#/) approved[$1] = 1; next } $1 in approved' \
    "$missing_list" "$work/go-only" > "$work/approved"
awk 'FILENAME == ARGV[1] { if ($0 !~ /^#/) approved[$1 " " $2] = 1; next } !(($1 " " $2) in approved)' \
    "$extra_list" "$work/extra" > "$work/extra-unapproved"
awk 'FILENAME == ARGV[1] { if ($0 !~ /^#/) approved[$1 " " $2] = 1; next } ($1 " " $2) in approved' \
    "$extra_list" "$work/extra" > "$work/extra-approved"
matched=$(comm -12 "$work/go" "$work/rust" | wc -l)
printf 'go=%s rust=%s matched=%s waived=%s missing=%s extra=%s extra_approved=%s\n' \
    "$(wc -l < "$work/go")" "$(wc -l < "$work/rust")" "$matched" \
    "$(wc -l < "$work/approved")" "$(wc -l < "$work/unapproved")" \
    "$(wc -l < "$work/extra-unapproved")" "$(wc -l < "$work/extra-approved")"
if [[ -s "$work/unapproved" ]]; then
    printf '\nMissing or differently typed in Rust\n'
    cat "$work/unapproved"
fi
if [[ -s "$work/extra-unapproved" ]]; then
    printf '\nAdditional or differently typed in Rust\n'
    cat "$work/extra-unapproved"
fi
if [[ -s "$work/extra-approved" ]]; then
    printf '\nApproved additional metric families in Rust\n'
    cat "$work/extra-approved"
fi
[[ ! -s "$work/unapproved" && ! -s "$work/extra-unapproved" ]]
