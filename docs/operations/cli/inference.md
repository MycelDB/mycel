# `mycel inference`

Configure inference package and catalog resources through the daemon.

Authentication mode: **operator**.

## Available commands

- `mycel inference package ...` (`packages` alias)
- `mycel inference endpoint ...` (`model-endpoint` alias)
- `mycel inference model ...`
- `mycel inference capability ...`
- `mycel inference vector-store ...`

List commands support `--page-size`, `--page-token`, and `--output json` where
paging is exposed by the daemon API.

```sh
mycel inference package apply examples/inference/standard-openai-embeddings.json
mycel inference package apply examples/inference/standard-openai-chat.json
mycel inference package list

mycel inference endpoint list
mycel inference endpoint disable openai
mycel inference endpoint enable openai

mycel inference model list --kind embedding
mycel inference capability list --operation embeddings
mycel inference vector-store list
```

Phase 12 removed the CLI adapters that called the retired
intelligence-access compatibility service family. Credentials, grants, authorization,
profiles, budgets and attempts remain available through their replacement Admin
Inference APIs, the supported SDKs and Console. The CLI does not translate those
replacement APIs back into the deleted compatibility contract.

## OpenAI-compatible output token parameter

OpenAI-compatible chat connectors serialize `maxOutputTokens` as `max_tokens`
by default. For models that require the newer field, set model or capability
metadata:

```json
{"output_token_parameter": "max_completion_tokens"}
```

Capability metadata takes precedence over model metadata.

## Related docs

- [CLI index](README.md)
- [Automation CLI](automation.md)
- [Operations](../README.md)
- [Semantic refactoring Phase 12](../../implementation/unreleased/semantic-refactoring/phase-12-obsolete-semantic-surface-removal-implementation-plan.md)
