package config

import (
	"cmp"
	"fmt"
	"math/big"
	"regexp"
	"strings"
)

const defaultWorkerSpec = "read:.75,write:.75,finalize:.5"

type WorkerCounts struct {
	Read, Write, Finalize int
}

// WithDefaults fills omitted phases, rounding their default fractions up.
func (w WorkerCounts) WithDefaults(procs int) WorkerCounts {
	return WorkerCounts{
		Read:     cmp.Or(w.Read, procs-procs/4),
		Write:    cmp.Or(w.Write, procs-procs/4),
		Finalize: cmp.Or(w.Finalize, procs-procs/2),
	}
}

var decimalWorkerValue = regexp.MustCompile(`^[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?$`)

func workerCount(value string, procs int) (int, error) {
	if !decimalWorkerValue.MatchString(value) {
		return 0, fmt.Errorf("invalid worker count %q", value)
	}
	n, ok := new(big.Rat).SetString(value)
	if !ok {
		return 0, fmt.Errorf("invalid worker count %q", value)
	}
	limit := new(big.Rat).SetInt64(int64(procs))
	if !strings.ContainsAny(value, ".eE") {
		if n.Sign() < 0 {
			return 0, fmt.Errorf("worker count %s is negative", value)
		}
		if n.Cmp(limit) >= 0 {
			return procs, nil
		}
		return max(1, int(n.Num().Int64())), nil
	}
	if n.Sign() <= 0 || n.Cmp(big.NewRat(1, 1)) > 0 {
		return 0, fmt.Errorf("worker fraction %s must be greater than 0 and at most 1", value)
	}
	// Keep decimal fractions exact so, for example, .14 of 100 rounds to 14.
	n.Mul(n, limit)
	whole := new(big.Int).Quo(n.Num(), n.Denom())
	if !n.IsInt() {
		return int(whole.Int64()) + 1, nil
	}
	return int(whole.Int64()), nil
}

func parseWorkers(spec string, procs int) (WorkerCounts, error) {
	var workers WorkerCounts
	for entry := range strings.SplitSeq(spec, ",") {
		stage, value, ok := strings.Cut(entry, ":")
		if !ok {
			return WorkerCounts{}, fmt.Errorf("expected stage:value, got %q", entry)
		}
		var dst *int
		switch strings.TrimSpace(stage) {
		case "read":
			dst = &workers.Read
		case "write":
			dst = &workers.Write
		case "finalize":
			dst = &workers.Finalize
		default:
			return WorkerCounts{}, fmt.Errorf("unknown worker stage %q", stage)
		}
		if *dst != 0 {
			return WorkerCounts{}, fmt.Errorf("duplicate worker stage %q", stage)
		}
		count, err := workerCount(strings.TrimSpace(value), procs)
		if err != nil {
			return WorkerCounts{}, fmt.Errorf("%s: %w", stage, err)
		}
		*dst = count
	}
	return workers.WithDefaults(procs), nil
}
