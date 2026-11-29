// Package orbitspace is the Go REST/SSE SDK for OrbitSpace application backends.
//
// Create a Client with an API Token or a ClientCredentials provider. Tasks,
// Invocations and Goals expose event-driven Observe/Wait helpers; API contains
// all generated public operations. Wire int64 values remain decimal strings.
//
// Observe/Wait stop at required input, approval, pause or a terminal state.
// They never automatically approve, reply, resume or cancel remote work.
// Persist stable idempotency keys and committed event cursors in your own store.
// Use DownloadFile for bounded, integrity-checked artifact transfers.
package orbitspace
