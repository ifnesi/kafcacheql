#!/bin/sh
# Same URL, settings and transform class as Zeppelin; each invocation is a plain JDBC client.
set -u
while :; do
    if java -Xmx512m --enable-native-access=ALL-UNNAMED \
        -cp /driver/kafcacheql-jdbc.jar:/transforms/shop-transforms.jar \
        io.github.ifnesi.kafcacheql.cli.Main \
        'jdbc:kafcacheql://broker:29092?config.file=/demo/kafcacheql.properties' 'SYNC shop-*'; then
        touch /tmp/synced
    else
        echo 'SYNC failed; the next run will try again in 60 s.' >&2
    fi
    sleep 60
done
