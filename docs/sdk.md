# VerityDB Public Go SDK (`pkg/client`)

External Go applications import only `veritydb/pkg/client` (zero `internal/*` types appear in exported signatures). A standalone compilable consumer lives at [examples/sdk_quickstart/main.go](../examples/sdk_quickstart/main.go).

## Minimal Workflow

```go
cfg, err := client.LoadClusterConfig("cluster.json")
cl, err := client.NewClient(client.Options{
    Cluster:        cfg,
    AttemptTimeout: 750 * time.Millisecond,
    TotalTimeout:   10 * time.Second,
})
defer cl.Close()

sess, err := client.InitSession("./my-session", cfg) // or OpenSession on restart
defer sess.Close() // never implicitly acknowledges a saved receipt

cmd, err := client.NewTransferCommand(sess.ClientID(), sess.NextSequence(), []byte("acct:A"), []byte("acct:B"), 125)
res, err := sess.Execute(ctx, cl, cmd) // persists PENDING before send, RESULT_READY before return
// Explicit acknowledgment only after caller safely records res.Saved:
_, err = sess.AcknowledgeResult(res.Saved.Sequence, res.Saved.ResultSHA256)

// Atomic multi-key strong read (fresh logged barrier, single snapshot):
rd, err := cl.GetMany(ctx, [][]byte{[]byte("acct:A"), []byte("acct:B")}, client.ReadOptions{
    Mode: client.ModeLinearizable,
})
```

## Outcome & Retry Decision Rules

| State | Sequence Consumed? | Safe Action |
| --- | --- | --- |
| `ACCEPTED_NEW` (`OK`) | Yes (at `V`) | Persist/handle receipt, then call `AcknowledgeResult` |
| `ACCEPTED_NEW` (business rejection) | Yes (at `V`, no mutations) | Inspect `Failure`, handle rejection, then acknowledge |
| `ACCEPTED_REPLAY` | Already consumed at `V` | Verify byte-identical cached `VDBRES01`; `carrying_entry_index > V` |
| `IDENTITY_REFUSED` (`REQUEST_ID_CONFLICT` / `SEQUENCE_GAP`) | No (boundary consumed, no cache change) | Stop auto-retry; inspect session identity |
| `UNKNOWN` / timeout / canceled | Ambiguous | Keep `PENDING`; call `sess.Resume` with exact same identity & bytes |
| `NOT_ADMITTED` (after prior `UNKNOWN`) | Still ambiguous (sticky `UNKNOWN`) | Never erase uncertainty; keep resuming same identity |
| `ErrResultPersistFailed` | Accepted remotely, local save failed | Re-run `sess.Resume` to obtain `ACCEPTED_REPLAY` |

Full specification: [docs/spec/client-and-packaging.md](spec/client-and-packaging.md). Concurrency rule: one unresolved operation per durable session directory; use distinct sessions for parallel requests.
