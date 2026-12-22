#!/bin/sh
# Checks commit messages against the commit rule: one line of
# `type: subject`, a type of the rule (`feat!` for a breaking change), a
# lowercase subject with no final period,
# 72 characters at most, and no Claude co-author. A commit of a bot is
# skipped.
#
#   scripts/check-commits.sh <range>    checks each commit of a git range
#   scripts/check-commits.sh --file F   checks the message being written in
#                                       F, as the commit-msg hook does
#
# Prints each fault and exits 1 when there is one.
set -eu

# Prints the fault of the message read on stdin, if any.
fault_of() {
    # Bytes, in every awk: the length below counts UTF-8 by hand.
    LC_ALL=C awk '
    { lines[++n] = $0 }
    END {
        while (n > 0 && lines[n] ~ /^[[:space:]]*$/) n--
        subject = lines[1]
        if (n == 0) { print "the message is empty"; exit }
        if (n > 1) {
            for (i = 2; i <= n; i++) if (tolower(lines[i]) ~ /co-authored-by:.*claude/) {
                print "Claude is named as a co-author"; exit
            }
            print "the message has more than one line"; exit
        }
        if (subject !~ /^(feat!?|fix|refactor|test|docs|ci|chore): /) {
            print "the subject is not `type: subject` with type feat, feat!, fix, refactor, test, docs, ci or chore"; exit
        }
        text = subject
        sub(/^[a-z]+!?: /, "", text)
        # A character is one byte that does not continue a UTF-8 sequence.
        characters = subject
        gsub(/[\200-\277]/, "", characters)
        if (text == "" || text ~ /^[[:space:]]/) { print "the subject is empty or starts with a space"; exit }
        if (text ~ /^[A-Z]/) { print "the subject does not start in lowercase"; exit }
        if (text ~ /\.$/) { print "the subject ends with a period"; exit }
        if (length(characters) > 72) { print "the subject is " length(characters) " characters, over 72"; exit }
    }'
}

if [ "${1:-}" = "--file" ]; then
    # A merge, which the range mode skips too, keeps the message git writes.
    if [ -f "$(git rev-parse --git-dir)/MERGE_HEAD" ]; then
        exit 0
    fi
    # The editor template: the diff of `git commit -v` below the scissors
    # line, and the comment lines in the comment character of the config.
    # With `-m`, git keeps a comment line in the message, and so does this
    # check; CI then refuses the second line.
    fault=$(sed '/^. -\{24\} >8 -\{24\}$/,$d' "$2" | git stripspace --strip-comments | fault_of)
    if [ -n "$fault" ]; then
        echo "commit message: $fault" >&2
        exit 1
    fi
    exit 0
fi

failed=0
# An assignment of its own, so that a failing git stops the script.
commits=$(git rev-list --no-merges "$1")
for commit in $commits; do
    # A bot, such as Dependabot, writes messages of its own form.
    case "$(git log -1 --format=%an "$commit")" in
    *"[bot]") continue ;;
    esac
    fault=$(git log -1 --format=%B "$commit" | fault_of)
    if [ -n "$fault" ]; then
        echo "$(git log -1 --format='%h %s' "$commit"): $fault" >&2
        failed=1
    fi
done
exit "$failed"
