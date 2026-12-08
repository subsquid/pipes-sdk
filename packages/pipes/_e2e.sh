#!/usr/bin/env bash
# End-to-end indexing time of the full SDK pipeline, with the profiler spans of each run.
# Modes: topic (full scan) and sets (lookahead with a set). Timelines go to /tmp/e2e.
mkdir -p /tmp/e2e
bench() { env "$@" npx tsx scripts/bench-factory-lookahead.ts || echo "{\"failed\":\"$*\"}"; }

for s in eth-sushi-v3:ethereum-mainnet:25500000:26000000:/tmp/bench-eth-sushi-v3-seed-26500001.sqlite \
         base-sushi-v3:base-mainnet:62000000:64000000:/tmp/bench-base-sushi-v3-seed-64000001.sqlite \
         eth-uni-v3:ethereum-mainnet:25500000:26000000:/tmp/bench-eth-uni-v3-seed-26500001.sqlite \
         base-uni-v3:base-mainnet:20000000:22000000:/tmp/seed-base-uni-v3.sqlite; do
  IFS=: read -r name dataset from to seed <<<"$s"
  for window in 20 100 400; do
    for mode in topic sets; do
      echo "{\"window\":$window,\"scenarioName\":\"$name\",\"modeName\":\"$mode\"}"
      bench SCENARIO=$name MODE=$mode FROM=$from TO=$to SEED_DB=$seed \
        TIMELINE=/tmp/e2e/$name-$mode-$window.jsonl \
        PORTAL_URL="https://internal.portal.sqd.dev/datasets/$dataset?buffer_size=$window"
    done
  done
done
