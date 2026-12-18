package db

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"fivetran.com/fivetran_sdk/destination/db/sql"
	"fivetran.com/fivetran_sdk/destination/db/values"
	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestDropStagingTable(t *testing.T) {
	ctx := context.Background()
	conn := getTestConnection(t, ctx, map[string]string{
		"host":     "localhost",
		"port":     "9000",
		"username": "default",
		"local":    "true",
	})
	defer conn.Close() //nolint:errcheck

	schema := "fivetran_test"
	// characters that are escaped in a SQL string and quoted in a mutation command
	target := "test staging-drop'" + strings.ReplaceAll(uuid.New().String(), "-", "_")
	qualifiedTarget, err := sql.GetQualifiedTableName(schema, target)
	require.NoError(t, err)
	require.NoError(t, conn.Exec(ctx, "CREATE DATABASE IF NOT EXISTS "+schema))
	require.NoError(t, conn.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (id Int64) ENGINE = MergeTree ORDER BY id", qualifiedTarget)))
	defer conn.Exec(ctx, fmt.Sprintf("DROP TABLE IF EXISTS %s", qualifiedTarget)) //nolint:errcheck
	require.NoError(t, conn.Exec(ctx, fmt.Sprintf("INSERT INTO %s SELECT number FROM numbers(1000)", qualifiedTarget)))

	newStaging := func(t *testing.T) (*stagingTable, sql.QualifiedTableName) {
		t.Helper()
		time.Sleep(2 * time.Millisecond) // the name carries the current millisecond
		staging, err := newStagingTable(schema, target, "delete", nil, []string{"id"})
		require.NoError(t, err)
		_, qualifiedStaging, err := staging.qualifiedNames()
		require.NoError(t, err)
		require.NoError(t, conn.Exec(ctx, fmt.Sprintf("CREATE TABLE %s (id Int64) ENGINE = MergeTree ORDER BY id", qualifiedStaging)))
		require.NoError(t, conn.Exec(ctx, fmt.Sprintf("INSERT INTO %s SELECT number FROM numbers(25)", qualifiedStaging)))
		return staging, qualifiedStaging
	}
	exists := func(t *testing.T, staging *stagingTable) bool {
		t.Helper()
		found, err := conn.CheckTableExists(ctx, schema, staging.name)
		require.NoError(t, err)
		return found
	}

	t.Run("no failed mutation", func(t *testing.T) {
		staging, _ := newStaging(t)
		conn.dropStagingTable(ctx, staging, false)
		require.False(t, exists(t, staging))
	})

	t.Run("failed mutation with nothing running", func(t *testing.T) {
		staging, _ := newStaging(t)
		conn.dropStagingTable(ctx, staging, true)
		require.False(t, exists(t, staging))
	})

	t.Run("failed mutation that still runs", func(t *testing.T) {
		staging, qualifiedStaging := newStaging(t)
		// slowed down so the delete outlives the cancelled request
		statement := strings.Replace(
			sql.GetHardDeleteStatement(qualifiedTarget, qualifiedStaging, staging.orderBy),
			" SETTINGS select_sequential_consistency = 1)", " WHERE sleepEachRow(0.1) = 0 SETTINGS select_sequential_consistency = 1)", 1)
		inUseQuery := sql.GetStagingTableInUseQuery(schema, target, staging.name, true)
		requestCtx, cancel := context.WithCancel(ctx)
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- conn.Exec(requestCtx, statement) }()
		require.Eventually(t, func() bool {
			inUse, err := conn.ExecBoolQuery(ctx, inUseQuery, stagingInUse, false)
			return err == nil && inUse
		}, 2*time.Second, 20*time.Millisecond)
		cancel()
		require.ErrorIs(t, <-done, context.Canceled)

		conn.dropStagingTable(requestCtx, staging, true)
		require.True(t, exists(t, staging), "dropped while the delete was still running")

		// the mutation alone, once its statement left system.processes, still counts as a user
		var mutationSeen bool
		require.Eventually(t, func() bool {
			var processes, mutations uint64
			name := values.QuoteAndEscapeString(staging.name)
			require.NoError(t, conn.QueryRow(ctx, fmt.Sprintf("SELECT count() FROM system.processes WHERE position(query, %s) > 0 AND position(query, 'system.processes') = 0", name)).Scan(&processes))
			require.NoError(t, conn.QueryRow(ctx, fmt.Sprintf("SELECT count() FROM system.mutations WHERE position(command, %s) > 0", name)).Scan(&mutations))
			mutationSeen = mutationSeen || mutations > 0
			return processes == 0
		}, 30*time.Second, 50*time.Millisecond)
		require.True(t, mutationSeen, "the mutation command does not contain the staging table name")

		require.Eventually(t, func() bool {
			conn.dropStagingTable(requestCtx, staging, true)
			return !exists(t, staging)
		}, 30*time.Second, 200*time.Millisecond, "not dropped after the delete finished")
		var left uint64
		require.NoError(t, conn.QueryRow(ctx, fmt.Sprintf("SELECT count() FROM %s WHERE id < 25", qualifiedTarget)).Scan(&left))
		require.Zero(t, left, "the delete was not applied")
	})
}
