package db

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type timeoutError struct{}

func (timeoutError) Error() string   { return "read tcp 10.0.0.1:1->10.0.0.2:9440: i/o timeout" }
func (timeoutError) Timeout() bool   { return true }
func (timeoutError) Temporary() bool { return true }

func TestIsMutationAcceptedErr(t *testing.T) {
	cases := map[string]struct {
		err  error
		want bool
	}{
		"replicas inactive (341)":        {&clickhouse.Exception{Code: 341}, true},
		"same query id running (216)":    {&clickhouse.Exception{Code: 216}, true},
		"wrapped 216":                    {fmt.Errorf("exec: %w", &clickhouse.Exception{Code: 216}), true},
		"other server error":             {&clickhouse.Exception{Code: 60}, false},
		"network read timeout":           {fmt.Errorf("query processing: %w", timeoutError{}), false},
		"timeout text without net.Error": {errors.New("failed to read packet: read: i/o timeout"), false},
		"context deadline":               {fmt.Errorf("exec: %w", context.DeadlineExceeded), false},
		"context cancelled":              {context.Canceled, false},
		"plain error":                    {errors.New("boom"), false},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			assert.Equal(t, c.want, isMutationAcceptedErr(c.err))
		})
	}
}

// A statement that never reached the server must not be reported as done because no mutation is pending.
func TestWaitAllMutationsCompletedKeepsUnprovenErrors(t *testing.T) {
	conn := &ClickHouseConnection{}
	for _, mutationErr := range []error{context.Canceled, context.DeadlineExceeded, timeoutError{}} {
		err := conn.WaitAllMutationsCompleted(t.Context(), mutationErr, "schema", "table")
		require.ErrorIs(t, err, mutationErr)
		require.NotErrorIs(t, err, ErrMutationPending)
	}
}
