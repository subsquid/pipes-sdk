CREATE TABLE IF NOT EXISTS token_balances (
    block_number UInt64,
    block_hash String,
    block_time UInt64,
    transaction_index UInt32,
    account String,
    token_address String,
    owner String,
    -- In whole tokens, with 18 decimals: a mint with more decimals loses the digits after the 18th
    amount Decimal(38, 18),
    sign Int8 DEFAULT 1,
    INDEX _sqd_rollback_idx block_number TYPE minmax GRANULARITY 1
) ENGINE = CollapsingMergeTree(sign)
ORDER BY (block_number, transaction_index, account);
