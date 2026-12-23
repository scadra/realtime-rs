#!/bin/sh
# Prints the git range of the commits a CI run checks: those of the pull
# request, or of the push. A force push has no earlier commit to start from,
# so the range is only its last commit. Reads BASE and HEAD, the commits of a
# pull request, and BEFORE, the commit before a push.
set -eu

if [ -n "${BASE:-}" ]; then
    echo "$BASE..$HEAD"
elif git merge-base --is-ancestor "${BEFORE:-}" "$HEAD" 2>/dev/null; then
    echo "$BEFORE..$HEAD"
else
    echo "$HEAD^!"
fi
