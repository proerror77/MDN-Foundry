# Model and streaming Functions

A read-only component can declare `models: ["Writer"]` and `stream: "text"` in its published implementation. The Wasmtime host exposes `eigos:models/language-model@0.1.0` with `generate(alias, messagesJson)` and `next()`. Emit each text segment with `eigos:function/streaming@0.2.0.emit(text)`. A Function returns its final value under the published JSON schema. A streamed prefix can be followed by an error or an interrupted connection.

Gateway, Worker and Indexer must share the same `EIGOS_FUNCTION_MODELS_FILE`. Example:

```json
{"Writer":{"provider":"ModelService","model":"writer-v1","endpoint":"https://models.example.com/v1/chat/completions","secret":"writer","maxTokens":512}}
```

The HTTPS endpoint implements Chat Completions SSE including `stream_options.include_usage`. The Function binding covers the alias, provider, model, endpoint, credential reference and token limit. Rotating the credential value keeps the binding stable. Configure the existing encrypted credential bundle and its key through `EIGOS_COMPONENT_SOURCE_SECRETS_FILE` and `EIGOS_COMPONENT_SOURCE_SECRETS_KEY_FILE`. Each owner needs an explicit provider/model clearance sufficient for the invocation's observed data. The runtime verifies current authority before dispatch and before releasing each provider segment. Model generation is unavailable inside edit Actions and in Scenario evaluations.

For HTTP, send `Accept: text/event-stream` to the usual Function evaluation endpoint. The SDK method `client.evaluateStream(name, input, options)` yields text chunks and the terminal validated result. PA clients call `stream_ontology_function` with an MCP progress token to receive incremental text. The invocation record includes supplied input/output tokens together with the count of model calls and the number that finished with a usage report. An interrupted stream retains the last counters the provider actually sent and is excluded from that completed-report count.

For deterministic offline tests, import `runFunction` from `@mdn-foundry/sdk/function-test` and supply a compiled component, the native host binary path, `streaming: true` and `models: { Writer: () => ['first', 'second'] }`. The returned `chunks` record the actual output from the guest component. A component with the published embedding contract can also produce vectors for authorized semantic indexing and search; the native regression exercises both JSONB and pgvector against independent TestRecord data.

# HTTP Sources

A component Function that declares `source: "Name"` sends JSON requests through `eigos:http/outgoing@0.1.0`, such as `{"path":"/v1/items","method":"GET"}`, with an optional string `body` and `contentType`. The runtime resolves the path against the Source's base URL, adds the Source credential and answers `{"status","contentType","body","retryAfter"}`; the component never sees the endpoint or the credential. Gateway, Worker and Indexer read the connections from the JSON file named by `EIGOS_COMPONENT_SOURCES_FILE`, and the credentials from the encrypted bundle described above.

A read-only Function may send `GET` and `HEAD`. A provider that answers over POST without changing anything, such as an embeddings or search API, lists those endpoints in `readPostPaths`, and a read-only Function may then POST to exactly those paths. Name only such endpoints: every other write is an Action effect. The list is part of the Source binding, so the Functions that use the Source are published again after it changes.

```json
{"EmbeddingProvider":{"baseUrl":"https://models.example.com/v1/","methods":["POST"],"bearerSecret":"embeddings","readPostPaths":["/v1/embeddings"]}}
```

# Retiring a semantic index

A semantic index is bound to the binding and version of its embedding Function, and every publication checks it against the candidate definition, so a publication that changes or removes that Function is refused while the index exists. To move an index to another embedding Function, publish the new Function next to the old one, configure and backfill an index for it, move searches to that index, and retire the old index:

```sh
node dist/engine/apps/engine.js retire-semantic-index <name>
```

The publisher (`EIGOS_PUBLISHER_SUBJECT`, which needs `manage_definition`) removes the index's configuration, vectors and cursors from every publication of the Ontology, including prepared candidates, on the admin connection under the publication lock. Searches by the retired name then find no index, and the name can be configured again. The next publication may change or remove the old embedding Function.
