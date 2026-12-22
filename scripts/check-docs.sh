#!/bin/sh
# Checks the doc comments of src and tests against the docs section of the
# style rule: no forbidden word, and no line over 100 characters that could
# wrap. It reads `///` and `//!` lines only, skips the code blocks fenced
# with ``` and the inline code, and leaves quoted text and link targets to
# the review. Prints each fault and exits 1 when there is one.
set -eu

cd "$(dirname "$0")/.."

# An assignment of its own, so that a failing git stops the script.
files=$(git ls-files 'src/*.rs' 'tests/*.rs')
test -n "$files"

# Bytes, in every awk: the patterns below match UTF-8 byte by byte.
echo "$files" | LC_ALL=C xargs awk '
FNR == 1 { in_code = 0 }
/^[[:space:]]*\/\/[\/!]/ && !/^[[:space:]]*\/\/\/\// {
    text = $0
    sub(/^[[:space:]]*\/\/[\/!][[:space:]]?/, "", text)
    if (text ~ /^```/) { in_code = !in_code; next }
    if (in_code) next
    gsub(/`[^`]*`/, "", text)
    lower = tolower(text)
    # The typographic apostrophe, as a plain one.
    gsub(/\342\200\231/, "'\''", lower)
    # A character is one byte that does not continue a UTF-8 sequence.
    line = $0
    columns = length(line) - gsub(/[\200-\277]/, "", line)
    fault = ""
    if (lower ~ /(^|[^[:alnum:]_])(will|should|just|simply)([^[:alnum:]_]|$)/) fault = "a forbidden word"
    else if (index(lower, "e.g.") || index(lower, "note that")) fault = "a forbidden phrase"
    else if (lower ~ /[[:alpha:]](n'\''t|'\''re|'\''ll|'\''ve|'\''d|'\''m)([^[:alnum:]]|$)/ || lower ~ /(^|[^[:alnum:]])(it|that|there|what|here|let)'\''s([^[:alnum:]]|$)/) fault = "a contraction"
    else if (index(text, "\342\200\224")) fault = "an em dash"
    else if (index(text, "**")) fault = "bold"
    else if (columns > 100 && text ~ /[^[:space:]][[:space:]]+[^[:space:]]/) fault = "a line over 100 characters"
    if (fault != "") {
        printf "%s:%d: %s: %s\n", FILENAME, FNR, fault, text
        failed = 1
    }
}
END { exit failed }
' || exit 1
