#!/bin/sh
# Build the screen, then run it as a normal Java process.
# Gradle is only used for the build. The page is not left attached to the Gradle daemon.
cd "$(dirname "$0")" || exit 2
./gradlew bootJar --quiet || exit 2
exec java -jar build/libs/ads-be-sanity-screen.jar
