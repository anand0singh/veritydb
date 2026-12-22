package raft_test

import (
	"context"
	"testing"
	"time"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/raft"
)

func BenchmarkComputeMajorityCommit(b *testing.B) {
	terms := []uint64{0, 1, 2, 2, 3, 4, 4, 5, 5, 5}
	termAt := func(idx uint64) (uint64, bool) {
		if idx < uint64(len(terms)) {
			return terms[idx], true
		}
		return 0, false
	}
	voters := [config.ExpectedVoterCount]string{"node-1", "node-2", "node-3"}
	rem := map[string]uint64{"node-2": 8, "node-3": 6}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		n, adv := raft.ComputeMajorityCommit(voters, 9, "node-1", rem, termAt, 5, 4, 0, 9)
		if !adv || n != 8 {
			b.Fatalf("unexpected commit result (%d,%v)", n, adv)
		}
	}
}

func BenchmarkLiveThreeNodeCommitSync(b *testing.B) {
	_, nodes, cleanup := startLiveNodesWithOpts(b, b.TempDir(), config.TimingConfig{
		HeartbeatMS:          20,
		ElectionTimeoutMinMS: 80,
		ElectionTimeoutMaxMS: 140,
	}, nil)
	defer cleanup()

	var leader *liveNode
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && leader == nil {
		for _, ln := range nodes {
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			st, err := ln.node.Status(ctx)
			cancel()
			if err == nil && st.Role == raft.RoleLeader && st.CurrentTermEntryCommitted {
				leader = ln
				break
			}
		}
		if leader == nil {
			time.Sleep(15 * time.Millisecond)
		}
	}
	if leader == nil {
		b.Fatalf("failed electing leader for benchmark")
	}

	cid := model.ClientID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	rawCmd, err := model.EncodeUserCommand(model.UserCommand{
		ClientID:  cid,
		Sequence:  1,
		Mutations: []model.Mutation{model.NewPutMutation([]byte("bench"), make([]byte, 256))},
	}, model.DefaultLimits())
	if err != nil {
		b.Fatal(err)
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		res, err := leader.node.Propose(ctx, rawCmd, true)
		cancel()
		if err != nil || res.Outcome != raft.ProposalCommitted {
			b.Fatalf("Propose %d failed: res=%+v err=%v", i, res, err)
		}
	}
	b.StopTimer()
}
