# OrbitSpace Go SDK

Go 1.24+ REST/SSE client for application backends. Public module:
`github.com/orbitmesh-official/orbitspace-go-sdk`.

This directory is the authoritative source in the OrbitSpace repository. Only
allowlisted SDK source, examples, tests and API contracts are mirrored to the
public distribution repository. A release uses a standard `v0.x.y` Go module
tag there; do not install a private control-plane protobuf package or infer
availability from this source version.

```sh
go get github.com/orbitmesh-official/orbitspace-go-sdk@v0.3.0
```

Use the install command after the public tag is available. The SDK does not
require a generator, Buf, protobuf, gRPC or Connect at application runtime.

```go
provider, err := orbitspace.NewClientCredentials(orbitspace.ClientCredentialsOptions{
    TokenURL: tokenEndpoint, ClientID: clientID, ClientSecret: secret,
    Scope: "tasks:read tasks:write artifacts:read",
})
if err != nil { return err }
client, err := orbitspace.New(orbitspace.Options{
    TokenProvider: provider, TenantID: tenantID, Retries: 2,
})
if err != nil { return err }
ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
defer cancel()
task, err := client.Tasks.Create(ctx, api.CreateTaskRequest{
    WorkspaceID: orbitspace.Ptr(workspaceID),
    WorkspaceAgentBindingID: orbitspace.Ptr(bindingID),
    Input: orbitspace.Ptr("Summarize the supplied document."),
    IdempotencyKey: orbitspace.Ptr(durableBusinessJobKey),
})
if err != nil { return err }
result, err := client.Tasks.Wait(ctx, *task.ID, orbitspace.ObserveOptions{})
if err != nil { return err }
// result.State may require input or approval. Completion is not assumed.
```

Imports:
```go
import (
    "context"
    "time"
    orbitspace "github.com/orbitmesh-official/orbitspace-go-sdk"
    "github.com/orbitmesh-official/orbitspace-go-sdk/api"
)
```

## Task interaction and recovery

Use `Tasks.InputRequests` / `Tasks.GetInput` to load the latest input request.
Call `Tasks.ReplyInput` with its exact `expected_state_version`, response and
one persistent `idempotency_key` per business reply. Load a fresh Task snapshot
before `Tasks.Resume`, `Pause`, `Retry` or `Cancel`; do not invent a version or
reuse a stale one. API Tokens and OAuth scopes do not replace project policy.

`WatchTask`, `WatchInvocation`, `WatchGoal` and `Watch` deliver raw SSE data to a
synchronous callback. `WatchOptions.After` is an opaque string (including values
above 2^53); reconnect uses `Last-Event-ID`. A received cursor is not a business
acknowledgement: commit side effects and cursor atomically, then restart from
that committed cursor. On missing history, use the documented event-page and
snapshot recovery contract; the SDK surfaces the API error without pretending
history is complete. REST snapshots are authoritative; Observe performs no
periodic reads while idle. A cancellable context is mandatory for streams.
Cancelling observation closes the connection but does not cancel the Task.

## Authentication, errors and retries

`Options.Token` supports backend API Tokens. `TokenProvider` supports your own
OIDC/PKCE token manager; never embed a confidential client secret in an app.
`NewClientCredentials` defaults to `client_secret_basic`; it also supports
`client_secret_post` and `private_key_jwt` with an assertion callback. Configure
the issuer's actual token endpoint; HTTPS is required except for loopback tests.
Issuance is single-flight per provider, cached with early renewal when expiry
exists, and bounded by its own timeout. Cancelled waiters do not cancel other
callers. On credential rotation, update the credential source and construct a
new provider; `Invalidate` only clears the current provider's access-token cache.
Providers are never shared implicitly across tenants or processes.

`APIError` exposes Status, Code, Message and RequestID; `OAuthError` never
reflects provider error descriptions or credential-bearing response bodies.
Inspect errors with `errors.As`; inspect cancellation with `errors.Is`.

REST defaults to a 30-second deadline. Configurable bounded retries cover only
GET/HEAD and transient responses, with jitter and Retry-After. Writes are never
replayed automatically, even with an idempotency key. For uncertain admission,
reconcile using the same durable key; do not create another business job. API
credentials are confined to the configured origin and base path; redirects
are disabled. Pass `HTTPClient` to configure a transport/proxy, not to override
these boundaries. Custom RoundTrippers must honor context and must not inject
credentials into unrelated destinations.

## Verified artifact downloads

`Artifacts.DownloadFile(ctx, artifactID, destination, DownloadOptions{MaxBytes: ...})`
obtains an authorized receipt, then fetches it without API authentication or
tenant headers. The API origin's `/api/v1/artifact-downloads/` prefix is the
default allowlist; S3/CDN destinations require explicit `Destinations` entries
with exact origins and slash-bounded prefixes. Redirects, expired receipts,
size mismatches and SHA-256 mismatches fail. Private staging files are removed
on failure; only a verified file atomically replaces the destination.

## Complete typed API and boundaries

`client.API.TaskServiceGetTaskWithResponse(ctx, id)` illustrates the generated
client. Package `api` includes all 330 admitted operations across the canonical
nine API families, including Skill management through Registry operations.
Decimal-string int64 fields and unknown string enum values are preserved. No
Worker/Host registration, platform administration or secret leasing is exposed.
The generated client's `WithResponse` methods return status-specific typed
responses; check the HTTP status and problem response. Resource helpers normalize
non-success results to `APIError`.

This is the REST/SSE application SDK, not an executor installation kit, A2A
message binding or Webhook signature verifier. Those integration contracts remain
separate. OAuth browser login, durable Inbox storage, approval policy, document
retention and customer/device isolation remain application responsibilities.

- [中文接入手册](https://docs.orbitspace.dev/zh-CN/developers/go-sdk/)
- [English handbook](https://docs.orbitspace.dev/en/developers/go-sdk/)
- [Developer Center](https://developer.orbitspace.dev/en/sdk/)
- [Public REST API](https://developer.orbitspace.dev/en/reference/tasks/)
- [Runnable backend example](examples/task/main.go)

Apache-2.0. See LICENSE.
