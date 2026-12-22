package sim_test

import (
	"testing"

	"veritydb/internal/config"
	"veritydb/internal/transport"
	"veritydb/internal/transport/sim"
	"veritydb/internal/transport/wire"
)

func BenchmarkSimSixProbes(b *testing.B) {
	cfg, err := config.LoadFile("../../../configs/cluster.local.example.json")
	if err != nil {
		b.Fatal(err)
	}
	pairs := [][2]string{
		{"node-1", "node-2"}, {"node-1", "node-3"},
		{"node-2", "node-1"}, {"node-2", "node-3"},
		{"node-3", "node-1"}, {"node-3", "node-2"},
	}
	ch := []byte("bench-sim")
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		s, err := sim.NewSimulator("bench", cfg, uint64(i+1), sim.DefaultSimBounds(), nil)
		if err != nil {
			b.Fatal(err)
		}
		for _, p := range pairs {
			if _, err := s.SubmitCall(p[0], p[1], transport.CallerContext{}, wire.MethodProbe,
				wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: ch}}, 10); err != nil {
				b.Fatal(err)
			}
		}
		if err := s.RunUntilIdle(); err != nil {
			b.Fatal(err)
		}
	}
}
