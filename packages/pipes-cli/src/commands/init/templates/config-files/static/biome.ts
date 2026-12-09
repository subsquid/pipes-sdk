export const biomeConfigTemplate = JSON.stringify(
  {
    // Keep in step with the @biomejs/biome version in dependencies.ts
    $schema: 'https://biomejs.dev/schemas/2.6.10/schema.json',
    files: {
      ignoreUnknown: true,
      includes: ['**/*.ts', '**/*.json', '!**/node_modules', '!**/dist', '!**/abi.support.ts'],
    },
    vcs: {
      enabled: true,
      clientKind: 'git',
      useIgnoreFile: true,
    },
    formatter: {
      enabled: true,
      indentStyle: 'space',
      indentWidth: 2,
      lineWidth: 120,
    },
    linter: {
      enabled: true,
      rules: {
        preset: 'recommended',
      },
    },
    javascript: {
      formatter: {
        quoteStyle: 'single',
        semicolons: 'asNeeded',
      },
    },
  },
  null,
  2,
)
