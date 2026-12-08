#!/usr/bin/env bash
# Splits the lookahead time into its parts: full scan (topic), lookahead with a set (sets),
# the set alone with no scan (fixed-set), and the factory scan alone (scan).
# Each run writes a timeline to /tmp/hood/<scenario>-<mode>-<window>.jsonl.
mkdir -p /tmp/hood
bench() { env "$@" npx tsx scripts/bench-factory-lookahead.ts || echo "{\"failed\":\"$*\"}"; }

for s in eth-sushi-v3:ethereum-mainnet:25500000:26000000:/tmp/bench-eth-sushi-v3-seed-26500001.sqlite \
         base-sushi-v3:base-mainnet:62000000:64000000:/tmp/bench-base-sushi-v3-seed-64000001.sqlite \
         eth-uni-v3:ethereum-mainnet:25500000:26000000:/tmp/bench-eth-uni-v3-seed-26500001.sqlite \
         base-uni-v3:base-mainnet:20000000:22000000:/tmp/seed-base-uni-v3.sqlite; do
  IFS=: read -r name dataset from to seed <<<"$s"
  for window in 20 100 400; do
    for mode in scan fixed-set sets topic; do
      echo "{\"window\":$window,\"scenarioName\":\"$name\",\"modeName\":\"$mode\"}"
      bench SCENARIO=$name MODE=$mode FROM=$from TO=$to SEED_DB=$seed \
        TIMELINE=/tmp/hood/$name-$mode-$window.jsonl \
        PORTAL_URL="https://internal.portal.sqd.dev/datasets/$dataset?buffer_size=$window"
    done
  done
done
