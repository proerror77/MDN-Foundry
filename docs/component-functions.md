# Model and streaming Functions

A read-only component can declare `models: ["Writer"]` and `stream: "text"` in its published implementation. The Wasmtime host exposes `eigos:models/language-model@0.1.0` with `generate(alias, messagesJson)` and `next()`. Emit each text segment with `eigos:function/streaming@0.2.0.emit(text)`. A Function returns its final value under the published JSON schema. A streamed prefix can be followed by an error or an interrupted connection.

Gateway, Worker and Indexer must share the same `EIGOS_FUNCTION_MODELS_FILE`. Example:

```json
{"Writer":{"provider":"ModelService","model":"writer-v1","endpoint":"https://models.example.com/v1/chat/completions","secret":"writer","maxTokens":512}}
```

The HTTPS endpoint implements Chat Completions SSE including `stream_options.include_usage`. The Function binding covers the alias, provider, model, endpoint, credential reference and token limit. Rotating the credential value keeps the binding stable. Configure the existing encrypted credential bundle and its key through `EIGOS_COMPONENT_SOURCE_SECRETS_FILE` and `EIGOS_COMPONENT_SOURCE_SECRETS_KEY_FILE`. Each owner needs an explicit provider/model clearance sufficient for the invocation's observed data. The runtime verifies current authority before dispatch and before releasing each provider segment. Model generation is unavailable inside edit Actions and in Scenario evaluations.

For HTTP, send `Accept: text/event-stream` to the usual Function evaluation endpoint. The SDK method `client.evaluateStream(name, input, options)` yields text chunks and the terminal validated result. PA clients call `stream_ontology_function` with an MCP progress token to receive incremental text. The invocation record includes supplied input/output tokens together with the count of model calls and the number that finished with a usage report. An interrupted stream retains the last counters the provider actually sent and is excluded from that completed-report count.

For deterministic offline tests, import `runFunction` from `@mdn-foundry/sdk/function-test` and supply a compiled component, the native host binary path, `streaming: true` and `models: { Writer: () => ['first', 'second'] }`. The returned `chunks` record the actual output from the guest component. A component with the published embedding contract can also produce vectors for authorized semantic indexing and search; the native regression exercises both JSONB and pgvector against independent TestRecord data.
