#!/usr/bin/env bash
# Short probe of the new bench modes, and the children in the base-uni-v3 seed.
for m in fixed-set sets scan; do
  SCENARIO=eth-sushi-v3 MODE=$m FROM=25500000 TO=26000000 \
    SEED_DB=/tmp/bench-eth-sushi-v3-seed-26500001.sqlite TIMELINE=/tmp/tl-probe-$m.jsonl \
    PORTAL_URL="https://internal.portal.sqd.dev/datasets/ethereum-mainnet?buffer_size=400" \
    npx tsx scripts/bench-factory-lookahead.ts 2>&1 | grep -E '^\{"scenario|rror|fixed-set\]' | cut -c1-300
  wc -l /tmp/tl-probe-$m.jsonl
done

ls -la /tmp/*base-uni*.sqlite
for db in /tmp/*base-uni*.sqlite; do
  echo "$db"
  node -e "
    const { DatabaseSync } = require('node:sqlite')
    const db = new DatabaseSync(process.argv[1], { readOnly: true })
    console.log(db.prepare('SELECT count(*) n, max(block_number) maxb, sum(block_number <= 22000000) upto22m, sum(block_number < 20000000) below20m FROM factory').get())
  " "$db"
done
