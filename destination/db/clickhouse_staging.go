package db

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"time"
	"unicode/utf8"

	"fivetran.com/fivetran_sdk/destination/common/benchmark"
	"fivetran.com/fivetran_sdk/destination/common/constants"
	csvfile "fivetran.com/fivetran_sdk/destination/common/csv"
	"fivetran.com/fivetran_sdk/destination/common/flags"
	"fivetran.com/fivetran_sdk/destination/common/log"
	"fivetran.com/fivetran_sdk/destination/common/types"
	"fivetran.com/fivetran_sdk/destination/db/sql"
	pb "fivetran.com/fivetran_sdk/proto"
)

// stagingTable is a helper table holding one chunk (up to staging_batch_size rows) of a batch file.
type stagingTable struct {
	name        string
	rows        int                // rows copied from the file
	schema      string             // shared with the destination table
	targetTable string             // destination table the staged rows are applied to
	columns     []*types.CSVColumn // staging table columns, in order
	orderBy     []string           // also the join columns against the destination table
}

const maxTableNameLength = 213

// newStagingTable names the staging table <table>_fivetran_tmp_<operation>_<unix millis>. ClickHouse 26.3
// accepts table names of at most 213 bytes minus the database name, so a longer result is cut: it keeps a
// prefix of the table name and a hash of the full name, which keeps distinct tables apart.
func newStagingTable(schemaName string, tableName string, operation string, columns []*types.CSVColumn, orderBy []string) (*stagingTable, error) {
	suffix := fmt.Sprintf("_fivetran_tmp_%s_%d", operation, time.Now().UnixMilli())
	base := tableName
	if room := maxTableNameLength - len(schemaName) - len(suffix); len(base) > room {
		sum := sha256.Sum256([]byte(tableName))
		hash := hex.EncodeToString(sum[:4])
		if room < len(hash) {
			return nil, fmt.Errorf("schema name %s (%d bytes) leaves no room for the staging table of %s: schema and table name together are limited to %d bytes and the staging table name needs %d",
				schemaName, len(schemaName), tableName, maxTableNameLength, len(hash)+len(suffix))
		}
		prefix := base[:max(room-len(hash)-1, 0)]
		for !utf8.ValidString(prefix) {
			prefix = prefix[:len(prefix)-1]
		}
		base = hash
		if prefix != "" {
			base = prefix + "_" + hash
		}
	}
	return &stagingTable{name: base + suffix, schema: schemaName, targetTable: tableName, columns: columns, orderBy: orderBy}, nil
}

func (s *stagingTable) qualifiedNames() (target sql.QualifiedTableName, staging sql.QualifiedTableName, err error) {
	if target, err = sql.GetQualifiedTableName(s.schema, s.targetTable); err != nil {
		return "", "", err
	}
	if staging, err = sql.GetQualifiedTableName(s.schema, s.name); err != nil {
		return "", "", err
	}
	return target, staging, nil
}

// HardDelete is called when processing "delete" CSVs. See also: sql.GetHardDeleteStatement
func (conn *ClickHouseConnection) HardDelete(
	ctx context.Context,
	schemaName string,
	table *pb.Table,
	reader *csvfile.CSVFileReader,
	csvColumns *types.CSVColumns,
	driverColumns *types.DriverColumns,
) (int, error) {
	return conn.applyStagedChunks(ctx, schemaName, table, reader, driverColumns, "delete", csvColumns.PrimaryKeys, nil,
		func(staging *stagingTable) (bool, error) {
			target, stagingName, err := staging.qualifiedNames()
			if err != nil {
				return false, err
			}
			statement := sql.GetHardDeleteStatement(target, stagingName, staging.orderBy)
			err = conn.execMutation(ctx, statement, staging.schema, staging.targetTable, hardDelete)
			return err != nil, err
		})
}

// ApplyEarliestStartHistory is called when processing "earliest start" CSVs of history mode: it removes the
// versions starting at or after the staged _fivetran_start, then closes the active one.
// See also: sql.GetDeleteOverlappingHistoryStatement, sql.GetCloseActiveHistoryRowsStatement
func (conn *ClickHouseConnection) ApplyEarliestStartHistory(
	ctx context.Context,
	schemaName string,
	table *pb.Table,
	reader *csvfile.CSVFileReader,
	csvColumns *types.CSVColumns,
	driverColumns *types.DriverColumns,
) (int, error) {
	start, err := csvColumns.FindColumn(constants.FivetranStart)
	if err != nil {
		return 0, err
	}
	return conn.applyStagedChunks(ctx, schemaName, table, reader, driverColumns, "earliest_start", historyKeys(csvColumns), start,
		func(staging *stagingTable) (bool, error) {
			target, stagingName, err := staging.qualifiedNames()
			if err != nil {
				return false, err
			}
			statement := sql.GetDeleteOverlappingHistoryStatement(target, stagingName, staging.orderBy)
			if err := conn.execMutation(ctx, statement, staging.schema, staging.targetTable, earliestStartDelete); err != nil {
				return true, err
			}
			return false, conn.closeActiveHistoryRows(ctx, staging, driverColumns, constants.FivetranStart)
		})
}

// CloseDeletedHistoryRows is called when processing "delete" CSVs of history mode: it closes the active
// version at the staged _fivetran_end. See also: sql.GetCloseActiveHistoryRowsStatement
func (conn *ClickHouseConnection) CloseDeletedHistoryRows(
	ctx context.Context,
	schemaName string,
	table *pb.Table,
	reader *csvfile.CSVFileReader,
	csvColumns *types.CSVColumns,
	driverColumns *types.DriverColumns,
) (int, error) {
	end, err := csvColumns.FindColumn(constants.FivetranEnd)
	if err != nil {
		return 0, err
	}
	return conn.applyStagedChunks(ctx, schemaName, table, reader, driverColumns, "delete", historyKeys(csvColumns), end,
		func(staging *stagingTable) (bool, error) {
			return false, conn.closeActiveHistoryRows(ctx, staging, driverColumns, constants.FivetranEnd)
		})
}

// historyKeys returns the primary keys without _fivetran_start. Fivetran marks it as a primary key in history
// mode, but matching on it turns the earliest-start range into an exact match; see
// https://github.com/fivetran/fivetran_partner_sdk/blob/main/how-to-handle-history-mode-batch-files.md#earliest_start_files
func historyKeys(csvColumns *types.CSVColumns) []*types.CSVColumn {
	return slices.DeleteFunc(slices.Clone(csvColumns.PrimaryKeys), func(col *types.CSVColumn) bool {
		return col.Name == constants.FivetranStart
	})
}

func (conn *ClickHouseConnection) closeActiveHistoryRows(
	ctx context.Context,
	staging *stagingTable,
	driverColumns *types.DriverColumns,
	endColumn string,
) error {
	target, stagingName, err := staging.qualifiedNames()
	if err != nil {
		return err
	}
	columnNames := make([]string, 0, len(driverColumns.Columns))
	for _, col := range driverColumns.Columns {
		columnNames = append(columnNames, col.Name)
	}
	statement, err := sql.GetCloseActiveHistoryRowsStatement(target, stagingName, columnNames, staging.orderBy, endColumn)
	if err != nil {
		return err
	}
	return conn.ExecStatement(ctx, statement, historyCloseActive, true)
}

// applyStagedChunks reads the file in chunks of staging_batch_size rows. Each chunk is copied to its own staging
// table, made of keys (also its ORDER BY) followed by value if given, then handed to apply and dropped.
// apply reports whether the error it returns comes from a mutation, see dropStagingTable.
// Returns the number of rows read.
func (conn *ClickHouseConnection) applyStagedChunks(
	ctx context.Context,
	schemaName string,
	table *pb.Table,
	reader *csvfile.CSVFileReader,
	driverColumns *types.DriverColumns,
	operation string,
	keys []*types.CSVColumn,
	value *types.CSVColumn,
	apply func(staging *stagingTable) (mutationFailed bool, err error),
) (int, error) {
	if len(keys) == 0 {
		return 0, fmt.Errorf("[%s] %s.%s: expected at least one primary key to match on", stagingChunk, schemaName, table.Name)
	}
	columns := slices.Clone(keys)
	if value != nil {
		columns = append(columns, value)
	}
	orderBy := make([]string, 0, len(keys))
	for _, col := range keys {
		orderBy = append(orderBy, col.Name)
	}
	totalRows := 0
	for {
		staging, err := conn.stageChunk(ctx, schemaName, table.Name, reader, driverColumns, operation, columns, orderBy)
		if err != nil || staging == nil {
			return totalRows, err
		}
		log.Notice(fmt.Sprintf("[%s] Staged %d rows in %s.%s", stagingChunk, staging.rows, staging.schema, staging.name))
		mutationFailed, err := apply(staging)
		conn.dropStagingTable(ctx, staging, mutationFailed)
		if err != nil {
			return totalRows, err
		}
		totalRows += staging.rows
	}
}

// stageChunk copies the next staging_batch_size rows of reader into a new staging table, or returns nil when
// the reader is exhausted. On failure the staging table is dropped before returning.
func (conn *ClickHouseConnection) stageChunk(
	ctx context.Context,
	schemaName string,
	tableName string,
	reader *csvfile.CSVFileReader,
	driverColumns *types.DriverColumns,
	operation string,
	columns []*types.CSVColumn,
	orderBy []string,
) (*stagingTable, error) {
	return benchmark.RunAndNoticeWithData(func() (*stagingTable, error) {
		staging, err := newStagingTable(schemaName, tableName, operation, columns, orderBy)
		if err != nil {
			return nil, err
		}
		_, stagingName, err := staging.qualifiedNames()
		if err != nil {
			return nil, err
		}
		if err := conn.fillStagingTable(ctx, staging, stagingName, reader, driverColumns); err != nil {
			conn.dropStagingTable(ctx, staging, false)
			return nil, err
		}
		if staging.rows == 0 {
			return nil, nil
		}
		return staging, nil
	}, string(stagingChunk))
}

// fillStagingTable creates the table on the first row read, so an exhausted reader creates nothing.
func (conn *ClickHouseConnection) fillStagingTable(
	ctx context.Context,
	staging *stagingTable,
	stagingName sql.QualifiedTableName,
	reader *csvfile.CSVFileReader,
	driverColumns *types.DriverColumns,
) error {
	limit := int(*flags.StagingBatchSize)
	for staging.rows < limit {
		batch, err := reader.ReadBatch(min(*flags.WriteBatchSize, uint(limit-staging.rows)))
		if err != nil {
			return err
		}
		if batch == nil {
			return nil
		}
		if staging.rows == 0 {
			createStmt := sql.GetCreateStagingTableStatement(stagingName, staging.columns, staging.orderBy, driverColumns)
			if err := conn.ExecStatement(ctx, createStmt, stagingCreate, false); err != nil {
				return err
			}
		}
		staging.rows += len(batch)
		log.Notice(fmt.Sprintf("[%s] Read batch of %d rows (total so far: %d)", stagingChunk, len(batch), staging.rows))
		toRow := func(csvRow []string) ([]any, error) { return ToStagingRow(csvRow, staging.columns) }
		if err := conn.InsertBatch(ctx, stagingName, mapErr(slices.Values(batch), toRow), string(stagingInsert)); err != nil {
			return err
		}
	}
	return nil
}

// dropStagingTable drops the staging table, even if ctx is already cancelled. After a failed mutation the
// table is kept while something still reads from it: the mutation may still be running on the server (a
// cancelled request does not stop it) and a mutation gets stuck if it loses its staging table.
// A leftover helper table is clutter, not a data issue, so failures are only logged.
func (conn *ClickHouseConnection) dropStagingTable(ctx context.Context, staging *stagingTable, mutationFailed bool) {
	dropCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Minute)
	defer cancel()
	if mutationFailed {
		query := sql.GetStagingTableInUseQuery(staging.schema, staging.targetTable, staging.name, conn.isLocal)
		inUse, err := conn.ExecBoolQuery(dropCtx, query, stagingInUse, false)
		if err != nil || inUse {
			log.Warn(fmt.Sprintf("[%s] Keeping staging table %s.%s (in use: %t, check error: %v). Drop it once no unfinished mutation in system.mutations references it", stagingChunk, staging.schema, staging.name, inUse, err))
			return
		}
	}
	_, stagingName, err := staging.qualifiedNames()
	if err == nil {
		err = conn.DropTable(dropCtx, stagingName)
	}
	if err != nil {
		log.Warn(fmt.Sprintf("[%s] Failed to drop staging table %s.%s: %v", stagingChunk, staging.schema, staging.name, err))
	}
}
