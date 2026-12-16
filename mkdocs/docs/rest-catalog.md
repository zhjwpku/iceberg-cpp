<!--
  ~ Licensed to the Apache Software Foundation (ASF) under one
  ~ or more contributor license agreements.  See the NOTICE file
  ~ distributed with this work for additional information
  ~ regarding copyright ownership.  The ASF licenses this file
  ~ to you under the Apache License, Version 2.0 (the
  ~ "License"); you may not use this file except in compliance
  ~ with the License.  You may obtain a copy of the License at
  ~
  ~   http://www.apache.org/licenses/LICENSE-2.0
  ~
  ~ Unless required by applicable law or agreed to in writing,
  ~ software distributed under the License is distributed on an
  ~ "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  ~ KIND, either express or implied.  See the License for the
  ~ specific language governing permissions and limitations
  ~ under the License.
-->

# REST catalog HTTP retries and timeouts

The REST catalog uses client settings for configuration discovery. It then merges
the server's defaults and overrides with the client settings for subsequent requests.

| Property | Default | Behavior |
| --- | --- | --- |
| `rest.client.connection-timeout-ms` | 0 | Time allowed to establish a connection. Zero uses the libcurl default. |
| `rest.client.socket-timeout-ms` | 0 | Total time per HTTP attempt. Zero disables the limit. |
| `rest.client.max-retries` | 5 | Maximum retries after the initial attempt. Must be positive. |
| `rest.client.user-agent` | `iceberg-cpp/<version>` | Used unless the request already has a `User-Agent` header. |

Both timeouts are in milliseconds. Negative values are treated as zero.
The total timeout includes connection setup, upload and download, even if data
keeps arriving. Each retry starts a new timeout. Time spent waiting between
attempts is separate.

## Retry policy

The client authenticates once and reuses the same request for each retry.

- GET, HEAD and DELETE retry HTTP 408, 429, 500, 502, 503 and 504.
- A POST without an idempotency key retries only HTTP 429. A 503 with
  `Retry-After` can leave the outcome of a commit unknown, so the client
  passes that response to the error handler.
- Form POSTs run once. OAuth token refresh handles its own retries.

The client decides whether to retry when the final response headers arrive.
It honors a positive `Retry-After` in seconds or a future HTTP date. Otherwise,
the wait starts at one second and doubles up to 64 seconds, with up to 10%
additional jitter. Waiting is synchronous and can exceed the per-attempt timeout.

GET, HEAD and DELETE also retry recoverable connection resets, empty replies
and HTTP/2 stream failures before the final headers are complete. These retries
have no delay. The client propagates DNS, connection setup, TLS and timeout
errors, as well as failures while reading the final response body.

## Idempotency keys

When the catalog advertises a positive ISO-8601 `idempotency-key-lifetime`
in the top level of `/v1/config` (for example, `PT30M`), the client generates a
fresh UUIDv7 for each namespace or table mutation. Retries reuse that key.
The catalog ignores static `header.Idempotency-Key` settings and lifetime
values from client properties, server defaults and overrides. A missing,
invalid or non-positive lifetime disables key-based retries.

A keyed POST can retry the same statuses and transport failures as a GET.
The client measures elapsed time with a monotonic clock. It skips retries
whose delay could exhaust the key lifetime and checks again after waiting.
For both POST and DELETE, libcurl checks expiry after connection setup,
before sending the retry. With libcurl older than 7.80.0, the client sends
the initial keyed mutation once and skips retries.

For a standalone `HttpClient`, supply the server's advertised lifetime in
`HttpClientOptions` and pass a unique `Idempotency-Key` per operation. Only
an explicit UUIDv7 on the request can enable key-based retries. A mutation
with an invalid key, an unknown lifetime, or a URL outside the configured
base URI is sent only once. The same applies if authentication changes
the key, method or URL.
OAuth form posts never use the catalog's retry window.

For temporary storage credentials, see [FileIO](file-io.md#storage-credentials).
