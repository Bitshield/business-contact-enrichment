#!/usr/bin/env bash
# Shared commit/push helper for the enrichment workflow -- used by both the
# per-cycle commit (inside the restart loop) and the final safety-net
# commit step, so there's one copy of this logic instead of two that can
# drift apart.
#
# Usage: commit-and-push.sh <shard> <commit-message>
#
# Confirmed live (shard 10, run 48563540451): the previous git-rebase-based
# retry kept hitting "error: could not apply ... Update shard 10 results"
# on every single attempt for 3+ hours straight, silently discarding every
# cycle's progress (git rebase replays commits line-by-line, which is
# conflict-prone for an append-only CSV being written to from two
# different points in history -- our own prior successful push plus
# whatever this cycle added). Root cause not fully pinned down, but a
# content-level union merge sidesteps the whole conflict class regardless
# of cause: fetch the remote's current copy of JUST this one file, union
# it with our local copy (header kept once, exact-duplicate lines
# dropped), and push that -- never relies on git's line-based conflict
# resolution for this file at all.
set -euo pipefail

SHARD="$1"
MESSAGE="$2"
FILE="results/shard_${SHARD}.csv"

[ -f "$FILE" ] || { echo "no $FILE on disk -- nothing to commit"; exit 0; }

# Nothing to do if this file has no local changes at all. `git diff` only
# compares TRACKED files -- for a brand-new shard whose output file has
# never been committed before, both `git diff` checks report clean even
# though the file is full of real data, since there's no tracked baseline
# to diff against yet. That silently discarded every single cycle's
# progress for every new shard (confirmed live: r00-r19, each processing
# thousands of rows per cycle with real emails/phones found, never
# committing a single byte). `git status --porcelain` correctly reports
# untracked files too, so it's the one check that's actually correct here.
if [ -z "$(git status --porcelain -- "$FILE")" ]; then
  echo "no local changes to $FILE this cycle"
  exit 0
fi

cp "$FILE" /tmp/local_shard.csv

for i in 1 2 3 4 5 6; do
  git fetch origin main -q

  if git cat-file -e "origin/main:$FILE" 2>/dev/null; then
    git show "origin/main:$FILE" > /tmp/remote_shard.csv
  else
    : > /tmp/remote_shard.csv
  fi

  # Union merge: header from our local copy once, then every data row from
  # either side, deduped by exact line match (safe -- resume logic already
  # guarantees the same fsq_place_id is never re-processed once it's in
  # OUTPUT_FILE, so a true duplicate id always carries identical content).
  {
    head -1 /tmp/local_shard.csv
    tail -n +2 /tmp/remote_shard.csv 2>/dev/null || true
    tail -n +2 /tmp/local_shard.csv
  } | awk 'NR==1{print; next} !seen[$0]++' > /tmp/merged_shard.csv

  cp /tmp/merged_shard.csv "$FILE"
  git add "$FILE"

  if git diff --cached --quiet; then
    echo "nothing new vs. origin/main after merging -- already in sync"
    exit 0
  fi

  git commit -q -m "$MESSAGE"

  if git push origin HEAD:main 2>&1; then
    echo "pushed successfully"
    exit 0
  fi

  echo "push failed (attempt $i) -- resetting to latest origin/main and re-merging"
  git fetch origin main -q
  git reset --mixed origin/main -q
  sleep $(( (RANDOM % 20) + 5 ))
done

echo "::error::Failed to push shard ${SHARD} results after all retries -- this cycle's progress was NOT saved"
exit 1
