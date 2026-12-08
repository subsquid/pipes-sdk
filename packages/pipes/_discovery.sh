#!/usr/bin/env bash
# The factory scan query alone against a full-scan query, per window.
for s in ethereum-mainnet:0xbaceb8ec6b9355dfc0269c18bac9d6e2bdc29c4f:25500000:26000000 \
         base-mainnet:0xc35dadb65012ec5796536bd9864ed8773abc74c4:62000000:64000000; do
  IFS=: read -r dataset factory from to <<<"$s"
  for window in 20 100 400; do
    for kind in discovery full; do
      npx tsx _discovery.mts "$dataset" "$factory" "$from" "$to" "$window" "$kind" 2>&1 | grep -E '^\{"dataset|rror' | cut -c1-300
    done
  done
done
