#!/usr/bin/env bash
# sqd-portal 0.17.0 on the temporary bench portal: the adaptive window (default) against the old
# behaviour (fixed window of 20, eager retry leases), for every mode. Timelines go to /tmp/v017.
mkdir -p /tmp/v017
bench() { env "$@" npx tsx scripts/bench-factory-lookahead.ts || echo "{\"failed\":\"$*\"}"; }

for s in eth-sushi-v3:ethereum-mainnet:25500000:26000000:/tmp/bench-eth-sushi-v3-seed-26500001.sqlite \
         base-sushi-v3:base-mainnet:62000000:64000000:/tmp/bench-base-sushi-v3-seed-64000001.sqlite \
         eth-uni-v3:ethereum-mainnet:25500000:26000000:/tmp/bench-eth-uni-v3-seed-26500001.sqlite \
         base-uni-v3:base-mainnet:20000000:22000000:/tmp/seed-base-uni-v3.sqlite; do
  IFS=: read -r name dataset from to seed <<<"$s"
  for window in adaptive fixed20; do
    params=""
    [ "$window" = fixed20 ] && params="?buffer_size=20&adaptive=false&lazy_lease=false"
    for mode in topic sets scan fixed-set; do
      echo "{\"window\":\"$window\",\"scenarioName\":\"$name\",\"modeName\":\"$mode\"}"
      bench SCENARIO=$name MODE=$mode FROM=$from TO=$to SEED_DB=$seed \
        TIMELINE=/tmp/v017/$name-$mode-$window.jsonl \
        PORTAL_URL="https://bench-load.portal.sqd.dev/datasets/$dataset$params"
    done
  done
done
