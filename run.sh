#!/bin/sh
# Compile and run the sanity client with the JDK on PATH. No other runtime.
cd "$(dirname "$0")" || exit 2
javac AdsBeSanity.java || exit 2
exec java AdsBeSanity "$@"
