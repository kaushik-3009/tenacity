package kv

import (
	"fmt"

	"github.com/kaushik-3009/tenacity/internal/linz"
)

// Model is the sequential specification of the KV for linearizability
// checking. Operations carry Op as Input and Result as Output. Every
// operation touches one key, so histories are partitioned per key.
func Model() linz.Model {
	return linz.Model{
		Partition: func(h []linz.Operation) [][]linz.Operation {
			by := map[string][]linz.Operation{}
			var keys []string
			for _, o := range h {
				k := o.Input.(Op).Key
				if _, ok := by[k]; !ok {
					keys = append(keys, k)
				}
				by[k] = append(by[k], o)
			}
			out := make([][]linz.Operation, 0, len(keys))
			for _, k := range keys {
				out = append(out, by[k])
			}
			return out
		},
		Init: func() any { return "" },
		Step: func(st, in, out any) (bool, any) {
			s, op, r := st.(string), in.(Op), out.(Result)
			switch op.Type {
			case Get:
				return r.Value == s, s
			case Put:
				return true, op.Value
			case Append:
				return true, s + op.Value
			case CAS:
				if s == op.Expect {
					return r.OK, op.Value
				}
				return !r.OK && r.Value == s, s
			}
			return false, s
		},
		Key: func(st any) string { return st.(string) },
		Describe: func(in, out any) string {
			op, r := in.(Op), out.(Result)
			switch op.Type {
			case Get:
				return fmt.Sprintf("get(%s) -> %q", op.Key, r.Value)
			case CAS:
				return fmt.Sprintf("cas(%s, %q -> %q) -> ok=%v (was %q)", op.Key, op.Expect, op.Value, r.OK, r.Value)
			}
			return fmt.Sprintf("%s(%s, %q)", op.Type, op.Key, op.Value)
		},
	}
}
