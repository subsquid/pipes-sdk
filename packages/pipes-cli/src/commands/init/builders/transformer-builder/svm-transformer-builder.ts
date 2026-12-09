import { BaseTransformerBuilder } from './base-transformer-builder.js'

export const template = `{{#deduplicatedImports}}
{{{.}}}
{{/deduplicatedImports}}

{{{envTemplate}}}

{{#transformerTemplates}}
{{{code}}}

{{/transformerTemplates}}
export async function main() {
  await solanaPortalStream({
    id: '{{pipeId}}',
    portal: { url: 'https://portal.sqd.dev/datasets/{{network}}', apiKey: env.PORTAL_API_KEY },
    outputs: {
{{#transformerTemplates}}
      {{{templateId}}},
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

export class SvmTransformerBuilder extends BaseTransformerBuilder<'svm'> {
  getTemplate(): string {
    return template
  }

  getNetworkImports(): string[] {
    return ['import { solanaPortalStream } from "@subsquid/pipes/solana"']
  }
}
