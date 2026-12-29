#!/bin/bash
# run.sh <path-to-library-dir> [--install-source SRC]
unset CDPATH   # with it set, `cd` prints the folder it chose
here=$(cd -- "$(dirname -- "$0")" && pwd) || exit 2
exec python3 -I -B -X utf8 "$here/harness.py" "$@"
