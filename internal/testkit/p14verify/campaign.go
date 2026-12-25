package p14verify

import (
	"fmt"
	"math/big"
	"math/rand"

	"veritydb/internal/model"
)

// GeneratedCommand packages one legal canonical VDBC entry with classification metadata.
type GeneratedCommand struct {
	ClientID    model.ClientID
	Sequence    uint64
	RawCanon    []byte
	Class       string // "put" | "same_put" | "del_present" | "del_absent" | "add_zero" | "transfer" | "overflow" | "replay" | "conflict" | "gap" | "noop"
	IsNoop      bool
	TransferAmt *big.Int
	SrcAccount  string
	DstAccount  string
}

// AccountPoolSize is the fixed synthetic account population used in transfer conservation tests.
const AccountPoolSize = 100

// GenerateSequentialTrace deterministically produces count legal ordered entries
// exercising PUT, same-value PUT, empty values, absent/present DELETE, recreation,
// zero ADD, signed-int64 overflow/underflow rejections, assertion ordering, no-ops,
// replays, conflicts, and gaps.
func GenerateSequentialTrace(seed int64, count int) ([]GeneratedCommand, error) {
	rng := rand.New(rand.NewSource(seed))
	lim := model.DefaultLimits()
	clients := make([]model.ClientID, 4)
	for i := range clients {
		clients[i][0] = 0x14
		clients[i][1] = byte(seed & 0xff)
		clients[i][15] = byte(i + 1)
	}
	nextSeq := make([]uint64, len(clients))
	lastRaw := make([][]byte, len(clients))
	keys := [][]byte{
		[]byte("k0"),
		[]byte("k1"),
		[]byte("bin\x00\xff"),
		[]byte("empty"),
		[]byte("acct/0"),
		[]byte("acct/1"),
	}
	out := make([]GeneratedCommand, 0, count)

	// Seed acct/0 and acct/1 cleanly with int64 values on first two steps if count >= 2.
	if count >= 2 {
		nextSeq[0] = 1
		raw, err := model.EncodeUserCommand(model.UserCommand{
			ClientID: clients[0],
			Sequence: 1,
			Mutations: []model.Mutation{
				model.NewPutMutation([]byte("acct/0"), model.EncodeInt64(1000)),
				model.NewPutMutation([]byte("acct/1"), model.EncodeInt64(300)),
			},
		}, lim)
		if err != nil {
			return nil, err
		}
		lastRaw[0] = raw
		out = append(out, GeneratedCommand{ClientID: clients[0], Sequence: 1, RawCanon: raw, Class: "put"})
	}

	for len(out) < count {
		ci := rng.Intn(len(clients))
		cid := clients[ci]
		pick := rng.Intn(12)
		if pick == 0 {
			out = append(out, GeneratedCommand{IsNoop: true, Class: "noop"})
			continue
		}
		if pick == 1 && len(lastRaw[ci]) > 0 {
			out = append(out, GeneratedCommand{ClientID: cid, Sequence: nextSeq[ci], RawCanon: lastRaw[ci], Class: "replay"})
			continue
		}
		if pick == 2 && nextSeq[ci] > 0 {
			// Same-identity altered payload conflict.
			raw, err := model.EncodeUserCommand(model.UserCommand{
				ClientID:  cid,
				Sequence:  model.Sequence(nextSeq[ci]),
				Mutations: []model.Mutation{model.NewPutMutation([]byte("conflict"), []byte(fmt.Sprintf("v-%d", rng.Intn(9999))))},
			}, lim)
			if err != nil {
				return nil, err
			}
			out = append(out, GeneratedCommand{ClientID: cid, Sequence: nextSeq[ci], RawCanon: raw, Class: "conflict"})
			continue
		}
		if pick == 3 {
			// Sequence gap without advancing nextSeq.
			raw, err := model.EncodeUserCommand(model.UserCommand{
				ClientID:  cid,
				Sequence:  model.Sequence(nextSeq[ci] + 2),
				Mutations: []model.Mutation{model.NewPutMutation([]byte("gap"), []byte("x"))},
			}, lim)
			if err != nil {
				return nil, err
			}
			out = append(out, GeneratedCommand{ClientID: cid, Sequence: nextSeq[ci] + 2, RawCanon: raw, Class: "gap"})
			continue
		}

		nextSeq[ci]++
		seq := nextSeq[ci]
		var cmd model.UserCommand
		cmd.ClientID = cid
		cmd.Sequence = model.Sequence(seq)
		class := "put"

		switch pick {
		case 4: // empty value put
			cmd.Mutations = []model.Mutation{model.NewPutMutation([]byte("empty"), []byte{})}
			class = "put"
		case 5: // same-value put
			cmd.Mutations = []model.Mutation{model.NewPutMutation([]byte("k0"), []byte("const"))}
			class = "same_put"
		case 6: // delete (may be absent or present)
			k := keys[rng.Intn(4)]
			cmd.Mutations = []model.Mutation{model.NewDeleteMutation(k)}
			class = "del_present"
		case 7: // zero ADD on acct/0
			cmd.Mutations = []model.Mutation{model.NewAddInt64Mutation([]byte("acct/0"), 0)}
			class = "add_zero"
		case 8: // transfer acct/0 -> acct/1 with assertion
			amt := int64(1 + rng.Intn(400))
			cmd.Assertions = []model.Assertion{model.NewAssertIntAtLeast([]byte("acct/0"), amt)}
			cmd.Mutations = []model.Mutation{
				model.NewAddInt64Mutation([]byte("acct/0"), -amt),
				model.NewAddInt64Mutation([]byte("acct/1"), amt),
			}
			class = "transfer"
		case 9: // signed overflow/underflow attempt
			k := []byte("extrema")
			if rng.Intn(2) == 0 {
				cmd.Mutations = []model.Mutation{model.NewPutMutation(k, model.EncodeInt64(1<<62))}
			} else {
				cmd.Mutations = []model.Mutation{model.NewAddInt64Mutation(k, 1<<62)}
			}
			class = "overflow"
		default: // binary key / value put
			k := keys[rng.Intn(4)]
			val := []byte{byte(rng.Intn(256)), byte(rng.Intn(256)), 0x00, 0xff}
			cmd.Mutations = []model.Mutation{model.NewPutMutation(k, val)}
			class = "put"
		}
		raw, err := model.EncodeUserCommand(cmd, lim)
		if err != nil {
			return nil, err
		}
		lastRaw[ci] = raw
		out = append(out, GeneratedCommand{ClientID: cid, Sequence: seq, RawCanon: raw, Class: class})
	}
	return out, nil
}
