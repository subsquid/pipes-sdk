import { BaseTransformerBuilder } from './base-transformer-builder.js'

export const template = `{{#deduplicatedImports}}
{{{.}}}
{{/deduplicatedImports}}

{{{envTemplate}}}

{{#transformerTemplates}}
{{{code}}}

{{/transformerTemplates}}
export async function main() {
{{^rpcFallback}}
  await evmPortalStream({
    id: '{{pipeId}}',
    portal: { url: 'https://portal.sqd.dev/datasets/{{network}}', apiKey: env.PORTAL_API_KEY },
{{/rpcFallback}}
{{#rpcFallback}}
  await evmStream({
    id: '{{pipeId}}',
    source: [
      { url: 'https://portal.sqd.dev/datasets/{{network}}', apiKey: env.PORTAL_API_KEY },
      { type: 'rpc', url: env.RPC_URL, name: 'rpc-fallback' },
    ],
{{/rpcFallback}}
    outputs: {
{{#transformerTemplates}}
{{#templateId}}
      {{{templateId}}},
{{/templateId}}
{{#templateIds}}
      {{{.}}},
{{/templateIds}}
{{/transformerTemplates}}
    },
  })
  .pipeTo({{{targetTemplate}}})
}

void main().catch((error) => {
  // A stop on SIGINT or SIGTERM is not a failure. Exit now, because an open database pool can keep the process alive.
  if (error instanceof PipelineStoppedError) {
    process.exit(0)
  }

  throw error
})
`

export class EvmTransformerBuilder extends BaseTransformerBuilder<'evm'> {
  getTemplate(): string {
    return template
  }

  getNetworkImports() {
    const entry = this.config.rpcFallback === true ? 'evmStream' : 'evmPortalStream'

    return [`import { ${entry} } from "@subsquid/pipes/evm"`]
  }
}
