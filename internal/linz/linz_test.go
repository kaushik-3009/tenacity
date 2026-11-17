package linz

import (
	"math/rand/v2"
	"sort"
	"strconv"
	"testing"
)

// A single register: input {write bool, v int}; output = read value.
type regIn struct {
	write bool
	v     int
}

var register = Model{
	Init: func() any { return 0 },
	Step: func(st, in, out any) (bool, any) {
		i := in.(regIn)
		if i.write {
			return true, i.v
		}
		return out.(int) == st.(int), st
	},
	Key: func(st any) string { return strconv.Itoa(st.(int)) },
}

func w(c int, v int, call, ret int64) Operation {
	return Operation{ClientID: c, Input: regIn{true, v}, Output: 0, Call: call, Return: ret}
}
func r(c int, v int, call, ret int64) Operation {
	return Operation{ClientID: c, Input: regIn{false, 0}, Output: v, Call: call, Return: ret}
}

func TestHandWritten(t *testing.T) {
	cases := []struct {
		name string
		h    []Operation
		want bool
	}{
		{"empty", nil, true},
		{"sequential", []Operation{w(1, 1, 0, 1), r(2, 1, 2, 3)}, true},
		{"read initial", []Operation{r(1, 0, 0, 1)}, true},
		{"read before write starts sees old", []Operation{r(2, 0, 0, 1), w(1, 1, 2, 3)}, true},
		{"read from the future", []Operation{r(2, 1, 0, 1), w(1, 1, 2, 3)}, false},
		{"concurrent read may see either", []Operation{w(1, 1, 0, 10), r(2, 1, 1, 2), r(3, 0, 3, 4)}, false}, // new then old: no
		{"concurrent read old then new", []Operation{w(1, 1, 0, 10), r(2, 0, 1, 2), r(3, 1, 3, 4)}, true},
		{"stale read after write returned", []Operation{w(1, 1, 0, 1), r(2, 0, 2, 3)}, false},
		{"never written value", []Operation{w(1, 1, 0, 5), r(2, 7, 1, 6)}, false},
		{"two concurrent writes, reads agree on order", []Operation{
			w(1, 1, 0, 10), w(2, 2, 0, 10), r(3, 2, 11, 12), r(4, 2, 13, 14)}, true},
		{"two concurrent writes, reads flip-flop", []Operation{
			w(1, 1, 0, 10), w(2, 2, 0, 10), r(3, 2, 11, 12), r(4, 1, 13, 14)}, false},
	}
	for _, c := range cases {
		if got := Check(register, c.h).OK; got != c.want {
			t.Errorf("%s: got %v want %v", c.name, got, c.want)
		}
	}
}

// genLinearizable builds a random concurrent history that is linearizable
// by construction: each op gets a hidden linearization point inside
// [call, return], outputs are computed by executing ops in point order.
func genLinearizable(rng *rand.Rand, clients, ops int) []Operation {
	type op struct {
		o     Operation
		point int64
	}
	var all []op
	free := make([]int64, clients) // next time each client may call
	for i := 0; i < ops; i++ {
		c := rng.IntN(clients)
		call := free[c] + int64(rng.IntN(5))
		ret := call + 1 + int64(rng.IntN(20))
		free[c] = ret + 1
		// Strictly inside the interval (times scaled by 1000 for resolution).
		point := call*1000 + 1 + int64(rng.IntN(int(ret-call)*1000-1))
		in := regIn{write: rng.IntN(2) == 0, v: 1 + rng.IntN(3)}
		all = append(all, op{Operation{ClientID: c, Input: in, Call: call, Return: ret}, point})
	}
	sort.Slice(all, func(i, j int) bool { return all[i].point < all[j].point })
	st := 0
	out := make([]Operation, len(all))
	for i, a := range all {
		in := a.o.Input.(regIn)
		if in.write {
			st = in.v
			a.o.Output = 0
		} else {
			a.o.Output = st
		}
		out[i] = a.o
	}
	return out
}

func TestRandomLinearizableHistoriesPass(t *testing.T) {
	for seed := uint64(1); seed <= 500; seed++ {
		rng := rand.New(rand.NewPCG(seed, 1))
		h := genLinearizable(rng, 1+rng.IntN(5), 5+rng.IntN(60))
		if res := Check(register, h); !res.OK {
			t.Fatalf("seed %d: false positive\n%s", seed, res.Explain(register))
		}
	}
}

// Corrupting a read to a value never written must always be caught.
func TestCorruptedReadIsCaught(t *testing.T) {
	caught := 0
	for seed := uint64(1); seed <= 300; seed++ {
		rng := rand.New(rand.NewPCG(seed, 2))
		h := genLinearizable(rng, 1+rng.IntN(5), 5+rng.IntN(60))
		var reads []int
		for i, o := range h {
			if !o.Input.(regIn).write {
				reads = append(reads, i)
			}
		}
		if len(reads) == 0 {
			continue
		}
		h[reads[rng.IntN(len(reads))]].Output = 99
		if Check(register, h).OK {
			t.Fatalf("seed %d: corrupted read not detected", seed)
		}
		caught++
	}
	if caught < 250 {
		t.Fatalf("only %d histories exercised", caught)
	}
}

func TestPartitionIsUsed(t *testing.T) {
	m := register
	calls := 0
	m.Partition = func(h []Operation) [][]Operation { calls++; return [][]Operation{h[:1], h[1:]} }
	// Each half alone is fine; together it would be a stale read.
	h := []Operation{w(1, 1, 0, 1), r(2, 0, 2, 3)}
	if !Check(m, h).OK || calls != 1 {
		t.Fatal("partitions not checked independently")
	}
}
