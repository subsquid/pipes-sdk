import { solanaQuery } from '@subsquid/pipes/solana'

interface TokenBalance {
  blockNumber: number
  blockHash: string
  blockTime: number
  transactionIndex: number
  account: string
  tokenAddress: string
  owner: string
  amount: number
}

const tokenBalances = solanaQuery()
  .addFields({
    block: {
      number: true,
      hash: true,
      timestamp: true,
    },
    tokenBalance: {
      transactionIndex: true,
      account: true,
      preMint: true,
      postMint: true,
      postDecimals: true,
      preOwner: true,
      postOwner: true,
      postAmount: true,
    },
  })
  .addTokenBalanceRequest({
    range: { from: '372,195,730' },
    request: {
      // You can filter in that way. it is much faster, but the query has a limit of 5000 addresses
      // postMint: ['tokenMintAddress']
    },
  })
  .build()
  .pipe((data) =>
    data.flatMap((block) =>
      block.tokenBalances.map((balance): TokenBalance => {
        // A new account has only post fields. A closed account has only pre fields, and its balance is 0.
        const closed = balance.postMint == null
        const tokenAddress = closed ? balance.preMint : balance.postMint
        const owner = closed ? balance.preOwner : balance.postOwner
        const amount = balance.postAmount ?? 0n
        const decimals = balance.postDecimals ?? 0

        return {
          blockNumber: block.header.number,
          blockHash: block.header.hash,
          blockTime: block.header.timestamp,
          transactionIndex: balance.transactionIndex,
          account: balance.account.toString(),
          tokenAddress: tokenAddress?.toString() ?? '',
          owner: owner?.toString() ?? '',
          amount: Number(amount) / 10 ** decimals,
        }
      }),
    ),
  )
