// Package testkit provides deterministic seeded fixture generators, a
// specification-only transfer oracle, and a minimal event-trace vocabulary for
// testing. Production packages and binaries must never import internal/testkit.
package testkit

import (
	"fmt"

	"veritydb/internal/model"
)

// Generator emits deterministic test values using an isolated splitmix64 PRNG.
// It holds no package-level state and is safe across independent test instances.
type Generator struct {
	seed  uint64
	state uint64
}

// NewGenerator creates a deterministic Generator initialized with seed.
func NewGenerator(seed uint64) *Generator {
	return &Generator{
		seed:  seed,
		state: seed,
	}
}

// Seed returns the initial seed used to construct this generator.
func (g *Generator) Seed() uint64 {
	return g.seed
}

// NextUint64 advances the isolated splitmix64 PRNG and returns 64 pseudo-random bits.
func (g *Generator) NextUint64() uint64 {
	g.state += 0x9e3779b97f4a7c15
	z := g.state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

// Intn returns a deterministic integer in [0, n) for n > 0.
func (g *Generator) Intn(n int) int {
	if n <= 0 {
		return 0
	}
	return int(g.NextUint64() % uint64(n))
}

// Bytes produces deterministic opaque bytes (including 0x00 and high non-UTF-8
// bytes) with length in [minLen, maxLen].
func (g *Generator) Bytes(minLen, maxLen int) []byte {
	if minLen < 0 {
		minLen = 0
	}
	if maxLen < minLen {
		maxLen = minLen
	}
	n := minLen
	if maxLen > minLen {
		n += g.Intn(maxLen - minLen + 1)
	}
	out := make([]byte, n)
	for i := 0; i < n; {
		r := g.NextUint64()
		for b := 0; b < 8 && i < n; b++ {
			out[i] = byte(r >> (8 * b))
			i++
		}
	}
	return out
}

// ClientID returns a deterministic non-zero test-only ClientID.
func (g *Generator) ClientID() model.ClientID {
	var id model.ClientID
	for {
		hi := g.NextUint64()
		lo := g.NextUint64()
		for i := 0; i < 8; i++ {
			id[i] = byte(hi >> (56 - 8*i))
			id[8+i] = byte(lo >> (56 - 8*i))
		}
		if !id.IsZero() {
			return id
		}
	}
}

// ValidUserCommand generates a bounded, structurally valid UserCommand for seq
// using distinct mutation keys.
func (g *Generator) ValidUserCommand(cid model.ClientID, seq model.Sequence, limits model.Limits) model.UserCommand {
	numAsserts := g.Intn(4)
	numMuts := g.Intn(4)
	if numAsserts+numMuts == 0 {
		numMuts = 1
	}

	asserts := make([]model.Assertion, 0, numAsserts)
	for i := 0; i < numAsserts; i++ {
		k := g.Bytes(1, minInt(24, limits.MaxKeyBytes))
		switch g.Intn(6) {
		case 0:
			asserts = append(asserts, model.NewAssertExists(k))
		case 1:
			asserts = append(asserts, model.NewAssertAbsent(k))
		case 2:
			v := g.Bytes(0, minInt(64, limits.MaxValueBytes))
			asserts = append(asserts, model.NewAssertValueEquals(k, v))
		case 3:
			asserts = append(asserts, model.NewAssertVersionEquals(k, model.Version(g.NextUint64()%1000)))
		case 4:
			asserts = append(asserts, model.NewAssertIntAtLeast(k, int64(g.NextUint64())))
		case 5:
			asserts = append(asserts, model.NewAssertIntEquals(k, int64(g.NextUint64())))
		}
	}

	muts := make([]model.Mutation, 0, numMuts)
	seen := make(map[string]struct{}, numMuts)
	for i := 0; i < numMuts; i++ {
		var k []byte
		if limits.MaxKeyBytes >= 8 {
			k = []byte(fmt.Sprintf("k-%04x-%x", i, g.Bytes(1, minInt(4, (limits.MaxKeyBytes-7)/2))))
			if len(k) > limits.MaxKeyBytes {
				k = k[:limits.MaxKeyBytes]
			}
		} else {
			// For very small MaxKeyBytes (1..7), encode the mutation index directly in raw bytes.
			k = []byte{byte(i)}
		}
		if _, dup := seen[string(k)]; dup {
			continue
		}
		seen[string(k)] = struct{}{}
		switch g.Intn(3) {
		case 0:
			v := g.Bytes(0, minInt(64, limits.MaxValueBytes))
			muts = append(muts, model.NewPutMutation(k, v))
		case 1:
			muts = append(muts, model.NewDeleteMutation(k))
		case 2:
			muts = append(muts, model.NewAddInt64Mutation(k, int64(g.NextUint64()%2000)-1000))
		}
	}

	return model.UserCommand{
		ClientID:   cid,
		Sequence:   seq,
		Assertions: asserts,
		Mutations:  muts,
	}
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}
