#!/bin/bash
#
# Pass/fail history of matching Daily jobs, for the daily-ci-triage skill:
# tells a persistent regression from a flaky test and finds the last green /
# first red boundary to bisect (vector-store SHA and scylla-nightly digest).
#
# usage: history.sh <job-name-regex> [runs]
#
#   history.sh 'alternator::'          # every alternator testcase, both arches
#   history.sh '\((vector_search_validator::)?reconnect[,:]' 30  # one testcase, last 30 runs
#
# The regex is matched against full job names, e.g.
# "daily-run-validator-tests (vector_search_validator::alternator::put_item, ubuntu-24.04-arm) / run-validator-tests".
# Before 2026-12-04 the testcase had no "vector_search_validator::" prefix
# ("(alternator::put_item, ..."); '\((vector_search_validator::)?<testcase>[,:]' matches both forms
# and, unlike '[(:]auth[,:]', not alternator::auth when asked for auth.
#
# Side effects: read-only `gh run list` and `gh api` GET calls. Writes
# files only under $HISTORY_CACHE when it is set; otherwise only under a
# temporary directory that it removes on exit.
#
# Env: REPO (default scylladb/vector-store), WORKFLOW (default daily.yml),
#      DIGESTS=0 to skip the scylla-nightly digest lookup (one log fetch per run),
#      PARALLEL (default 8) runs fetched at once,
#      HISTORY_CACHE=<dir> to keep each run's jobs and digest there and reuse
#      them on the next call. A completed run attempt never changes, so the
#      cache is keyed by run id and attempt and needs no expiry. Point several
#      calls of one triage at the same directory: their run ranges overlap.
#
# Output: a header, then one tab-separated line per completed run, newest
# first. `matched` is failed/ran among the matching jobs that finished with a
# result; `skipped` counts matching jobs that never ran (e.g. a build failed
# upstream of them) and `cancelled` those cut off before finishing. Neither
# is a pass or a test failure: a cancellation is infra, unless its log shows
# a test that hung until the job was killed. `run` is the whole run's
# conclusion; `saved` says whether the run promoted its digest to
# valid-scylla-nightly-digest (which PR CI then tests against). `digest` is
# "-" when the run has none and "?" when its log could not be fetched. A run
# whose jobs could not be fetched prints ERR in `matched`. The last line is
# `# end: <n> runs`; output without it is incomplete (the script is still
# running, or it was killed), not a short history. Warnings go to stderr.
#
# Rows are per job, not per failure signature: a red row says the job
# failed, not why. Confirm the signature of the boundary runs with
# extract-failures.sh before calling a failure persistent.

set -euo pipefail

usage() {
    echo "usage: $0 <job-name-regex> [runs]" >&2
    exit 1
}

[[ $# -ge 1 && $# -le 2 ]] || usage
pattern=$1
runs=${2:-14}
[[ $runs =~ ^[0-9]+$ ]] || usage
repo=${REPO:-scylladb/vector-store}
workflow=${WORKFLOW:-daily.yml}
digests=${DIGESTS:-1}

jq -n --arg p "$pattern" '"" | test($p)' >/dev/null 2>&1 || {
    echo "error: invalid regex: $pattern" >&2
    exit 1
}

# Filter and sort locally: `gh run list --status completed` has been seen to
# return an unrelated, months-old page of runs now and then.
list=$(gh run list -R "$repo" --workflow "$workflow" --limit $((runs + 10)) \
    --json databaseId,createdAt,event,headSha,conclusion,status,attempt |
    jq -r --argjson n "$runs" '[.[] | select(.status == "completed")]
        | sort_by(.createdAt) | reverse | .[:$n][]
        | [.databaseId, .createdAt, .event, .headSha, .conclusion, .attempt] | @tsv')

newest=$(head -n1 <<<"$list" | cut -f2)
if [[ -n $newest ]] && (($(date -u +%s) - $(date -u -d "$newest" +%s) > 3 * 86400)); then
    echo "warn: newest completed run is from $newest; the run list may be stale" >&2
fi

parallel=${PARALLEL:-8}
[[ $parallel =~ ^[1-9][0-9]*$ ]] || usage
if [[ -n ${HISTORY_CACHE:-} ]]; then
    dir=$HISTORY_CACHE
    mkdir -p "$dir"
else
    dir=$(mktemp -d)
    trap 'rm -rf "$dir"' EXIT
fi

# Writes <dir>/<run>-<attempt>.jobs (the jobs of that attempt, as JSON) and,
# unless DIGESTS=0, .digest. Each file appears only once complete, so a cache
# never holds a partial answer. Never fails: a missing .jobs file is the
# error, reported when the rows are printed.
fetch_run() {
    local run_id=$1 attempt=$2 key=$1-$2 total page pages jobs digest_job log digest
    local out=$dir/$key.jobs
    if [[ ! -s $out ]]; then
        # REST with explicit pages: `gh run view --json jobs` costs ~7 s a run
        # against ~1.5 s here, and `--paginate` can stop after the first page.
        # The jobs of the listed attempt, not of the latest one: a rerun
        # started since the list was fetched must not land under this key.
        jobs='[]'
        page=1
        pages=1
        while ((page <= pages)); do
            local resp
            resp=$(gh api "repos/$repo/actions/runs/$run_id/attempts/$attempt/jobs?per_page=100&page=$page" \
                --jq '{total: .total_count, jobs: [.jobs[] | {id, name, conclusion}]}' \
                </dev/null 2>/dev/null) || return 0
            total=$(jq -r .total <<<"$resp")
            pages=$(((total + 99) / 100))
            jobs=$(jq -c --argjson more "$(jq -c .jobs <<<"$resp")" '. + $more' <<<"$jobs")
            page=$((page + 1))
        done
        [[ $(jq length <<<"$jobs") == "$total" ]] || return 0
        printf '%s\n' "$jobs" >"$out.tmp.$$" && mv "$out.tmp.$$" "$out"
    fi
    [[ $digests != 0 && ! -s $dir/$key.digest ]] || return 0
    digest_job=$(jq -r '[.[] | select(.name | test("get-scylla-nightly-digest"))][0].id // empty' "$out")
    [[ -n $digest_job ]] || return 0
    if log=$(gh api "repos/$repo/actions/jobs/$digest_job/logs" </dev/null 2>/dev/null); then
        digest=$(grep -oE 'sha256:[0-9a-f]{64}' <<<"$log" | tail -n1 | cut -c8-19 || true)
        # A log that was fetched but names no digest is cached as "-", as
        # the old script printed it; only a failed fetch is "?" and retried.
        printf '%s\n' "${digest:--}" >"$dir/$key.digest.tmp.$$" &&
            mv "$dir/$key.digest.tmp.$$" "$dir/$key.digest"
    fi
    return 0
}

while IFS=$'\t' read -r run_id _ _ _ _ attempt; do
    [[ -n $run_id ]] || continue
    fetch_run "$run_id" "$attempt" &
    while (($(jobs -rp | wc -l) >= parallel)); do
        wait -n || true
    done
done <<<"$list"
wait

printf 'run_id\tcreated\tevent\tsha\tdigest\tmatched\tskipped\tcancelled\trun\tsaved\tfailed_jobs\n'
matched_any=0
rows=0
while IFS=$'\t' read -r run_id created event sha conclusion attempt; do
    [[ -n $run_id ]] || continue
    rows=$((rows + 1))
    key=$run_id-$attempt
    if [[ ! -s $dir/$key.jobs ]]; then
        echo "warn: run $run_id: could not fetch jobs" >&2
        printf '%s\t%s\t%s\t%s\t-\tERR\t-\t-\t%s\t-\t\n' "$run_id" "$created" "$event" "${sha:0:10}" "$conclusion"
        continue
    fi
    digest="-"
    if [[ $digests != 0 ]]; then
        if [[ -s $dir/$key.digest ]]; then
            digest=$(<"$dir/$key.digest")
        elif jq -e 'any(.[]; .name | test("get-scylla-nightly-digest"))' "$dir/$key.jobs" >/dev/null; then
            digest="?"
        fi
    fi
    row=$(jq -r --arg p "$pattern" --arg run_id "$run_id" --arg created "$created" --arg event "$event" \
        --arg sha "${sha:0:10}" --arg digest "$digest" --arg conclusion "$conclusion" '
        [.[] | select(.name | test($p))] as $m
        | [$m[] | select(.conclusion == "skipped")] as $s
        | [$m[] | select(.conclusion == "cancelled")] as $c
        | [$m[] | select(.conclusion != "skipped" and .conclusion != "cancelled")] as $ran
        | [$ran[] | select(.conclusion != "success")] as $f
        | ([.[] | select(.name | test("save-scylla-nightly-digest")) | .conclusion][0] == "success") as $saved
        | [$run_id, $created, $event, $sha, $digest, "\($f | length)/\($ran | length)", ($s | length), ($c | length), $conclusion,
           (if $saved then "yes" else "no" end),
           ([$f[] | .name | sub(" / run-validator-tests$"; "")] | join("; "))] | @tsv
    ' "$dir/$key.jobs")
    [[ $(cut -f6 <<<"$row") == */0 && $(cut -f7 <<<"$row") == 0 && $(cut -f8 <<<"$row") == 0 ]] || matched_any=1
    echo "$row"
done <<<"$list"

if ((matched_any == 0)); then
    echo "warn: no job matched '$pattern' in any run; check the regex against the job names" >&2
fi
# Last, so that a reader of a redirected file can tell a finished history from
# one still being written or cut off by a kill.
printf '# end: %d runs\n' "$rows"
