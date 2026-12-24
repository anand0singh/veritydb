// Standalone external application demonstrating VerityDB's public pkg/client SDK
// without importing any veritydb/internal/* packages (FTTDB-P12-01 P12-SDK-01).
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"time"

	"veritydb/pkg/client"
)

func main() {
	if len(os.Args) != 3 {
		fmt.Fprintln(os.Stderr, "usage: sdk_quickstart <cluster.json> <session-dir>")
		os.Exit(2)
	}
	cfg, err := client.LoadClusterConfig(os.Args[1])
	if err != nil {
		fmt.Fprintf(os.Stderr, "load config: %v\n", err)
		os.Exit(2)
	}
	cl, err := client.NewClient(client.Options{
		Cluster:        cfg,
		AttemptTimeout: 750 * time.Millisecond,
		TotalTimeout:   10 * time.Second,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "new client: %v\n", err)
		os.Exit(2)
	}
	defer func() { _ = cl.Close() }()

	sess, err := client.OpenSession(os.Args[2], cfg)
	if errors.Is(err, client.ErrStorageIO) {
		sess, err = client.InitSession(os.Args[2], cfg)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "open/init session: %v\n", err)
		os.Exit(7)
	}
	defer func() { _ = sess.Close() }()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Build an atomic synthetic account initialization draft using immutable copies.
	draft, err := client.NewCommandBuilder(client.ClientID{}, 0).
		AssertAbsent([]byte("acct:A")).
		AssertAbsent([]byte("acct:B")).
		Put([]byte("acct:A"), client.EncodeInt64(1000)).
		Put([]byte("acct:B"), client.EncodeInt64(300)).
		BuildDraft()
	if err != nil {
		fmt.Fprintf(os.Stderr, "build draft: %v\n", err)
		os.Exit(2)
	}

	rr, err := sess.ExecuteDraft(ctx, cl, draft)
	if errors.Is(err, client.ErrResultPersistFailed) {
		fmt.Fprintf(os.Stderr, "remote accepted but local receipt persist failed; reopen session\n")
		os.Exit(7)
	}
	if errors.Is(err, client.ErrUnknownOutcome) {
		fmt.Fprintf(os.Stderr, "outcome unknown; resume same session (do NOT create a new ID)\n")
		os.Exit(6)
	}
	if err != nil && !errors.Is(err, client.ErrBusinessRejected) {
		fmt.Fprintf(os.Stderr, "execute draft: %v\n", err)
		os.Exit(9)
	}
	if rr.Saved == nil {
		fmt.Fprintln(os.Stderr, "no saved receipt available")
		os.Exit(9)
	}

	// Acknowledge receipt explicitly before issuing a subsequent operation.
	if _, err := sess.AcknowledgeResult(rr.Saved.Sequence, rr.Saved.ResultSHA256); err != nil {
		fmt.Fprintf(os.Stderr, "ack receipt: %v\n", err)
		os.Exit(7)
	}

	// Default LINEARIZABLE multi-key snapshot read.
	snap, err := cl.GetMany(ctx, [][]byte{[]byte("acct:A"), []byte("acct:B")}, client.ReadOptions{})
	if err != nil {
		fmt.Fprintf(os.Stderr, "get-many: %v\n", err)
		os.Exit(5)
	}
	aBytes, _ := snap.Items[0].ValueBytes()
	bBytes, _ := snap.Items[1].ValueBytes()
	aVal, _ := client.DecodeInt64(aBytes)
	bVal, _ := client.DecodeInt64(bBytes)
	fmt.Printf("snapshot=%d mode=%s node=%s A=%d B=%d total=%d\n",
		snap.SnapshotVersion, snap.ServedMode, snap.NodeID, aVal, bVal, aVal+bVal)
}
