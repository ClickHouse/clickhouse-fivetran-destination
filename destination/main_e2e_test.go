package main

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"fivetran.com/fivetran_sdk/destination/cmd"
	"fivetran.com/fivetran_sdk/destination/common/flags"
	"fivetran.com/fivetran_sdk/destination/db/config"
	"fivetran.com/fivetran_sdk/destination/service"
	pb "fivetran.com/fivetran_sdk/proto"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Runs the destination app, invokes SDK tester with a given input file, and verifies the output from ClickHouse.
// See also:
// - https://github.com/fivetran/fivetran_sdk/tree/main/tools/destination-tester for the SDK tester docs
// - Makefile:test for the SDK tester run command
// - sdk_tests/*.json for the input files

func TestAllDataTypes(t *testing.T) {
	fileName := "input_all_data_types.json"
	tableName := "all_data_types"
	startServer(t)
	runSDKTestCommand(t, fileName)
	assertTableRowsWithFivetranID(t, tableName, [][]string{
		{"true", "42", "144", "100500", "100.5", "200.5", "42.42",
			"2024-05-07", "2024-04-05 15:33:14", "2024-02-03 12:44:22.123456789",
			"foo", "{\"a\": 1,\"b\": 2}", "<a>1</a>", "FFFA", "15:00", "abc-123-xyz", "false"},
		{"false", "-42", "-144", "-100500", "-100.5", "-200.5", "-42.42",
			"2021-02-03", "2021-06-15 04:15:16", "2021-02-03 14:47:45.234567890",
			"bar", "{\"c\": 3,\"d\": 4}", "<b>42</b>", "FFFE", "12:42", "vbn-543-hjk", "false"}})
	assertTableColumns(t, tableName, [][]string{
		{"b", "Nullable(Bool)", ""},
		{"i16", "Nullable(Int16)", ""},
		{"i32", "Nullable(Int32)", ""},
		{"i64", "Nullable(Int64)", ""},
		{"f32", "Nullable(Float32)", ""},
		{"f64", "Nullable(Float64)", ""},
		{"dec", "Nullable(Decimal(10, 4))", ""},
		{"d", "Nullable(Date32)", ""},
		{"dt", "Nullable(DateTime64(0, 'UTC'))", ""},
		{"utc", "Nullable(DateTime64(9, 'UTC'))", ""},
		{"s", "Nullable(String)", ""},
		{"j", "Nullable(String)", "JSON"},
		{"x", "Nullable(String)", "XML"},
		{"bin", "Nullable(String)", "BINARY"},
		{"nt", "Nullable(String)", "NAIVE_TIME"},
		{"_fivetran_synced", "DateTime64(9, 'UTC')", ""},
		{"_fivetran_id", "String", ""},
		{"_fivetran_deleted", "Bool", ""}})
}

func TestMutateAfterAlter(t *testing.T) {
	fileName := "input_mutate_after_alter.json"
	tableName := "mutate_after_alter"
	startServer(t)
	runSDKTestCommand(t, fileName)
	assertTableRowsWithPK(t, tableName, [][]string{
		{"1", "200", "asd", "zxc", "\\N", "\\N", "false"},
		{"2", "50", "\\N", "\\N", "<c>99</c>", "DD", "false"},
		{"4", "20.5", "x", "\\N", "<d>77</d>", "\\N", "false"}})
	assertTableColumns(t, tableName, [][]string{
		{"id", "Int32", ""},
		{"amount", "Nullable(Float32)", ""},
		{"s1", "Nullable(String)", ""},
		{"s2", "Nullable(String)", ""},
		{"s3", "Nullable(String)", "XML"},
		{"s4", "Nullable(String)", "BINARY"},
		{"_fivetran_synced", "DateTime64(9, 'UTC')", ""},
		{"_fivetran_deleted", "Bool", ""}})
}

func TestUpdateAndHardDelete(t *testing.T) {
	fileName := "input_update_and_hard_delete.json"
	tableName := "update_and_delete"
	startServer(t)
	runSDKTestCommand(t, fileName)
	assertTableRowsWithPK(t, tableName, [][]string{
		{"1", "1111", "false"},
		{"2", "two", "false"}})
	assertTableColumns(t, tableName, [][]string{
		{"id", "Int32", ""},
		{"name", "Nullable(String)", ""},
		{"_fivetran_synced", "DateTime64(9, 'UTC')", ""},
		{"_fivetran_deleted", "Bool", ""}})
}

func TestSoftDelete(t *testing.T) {
	fileName := "input_soft_delete.json"
	tableName := "soft_delete_table"
	startServer(t)
	runSDKTestCommand(t, fileName)
	assertTableRowsWithPK(t, tableName, [][]string{
		{"1", "\\N", "false"},
		{"2", "two", "false"},
		{"3", "three", "true"},
		{"4", "four", "true"},
		{"5", "\\N", "true"}})
	assertTableColumns(t, tableName, [][]string{
		{"id", "Int32", ""},
		{"name", "Nullable(String)", ""},
		{"_fivetran_synced", "DateTime64(9, 'UTC')", ""},
		{"_fivetran_deleted", "Bool", ""}})
}

func TestUTCDateTimePrimaryKey(t *testing.T) {
	fileName := "input_utc_datetime_pk.json"
	tableName := "utc_datetime_pk"
	startServer(t)
	runSDKTestCommand(t, fileName)
	assertTableRowsWithPKColumns(t, tableName, [][]string{
		{"144", "2024-01-14 15:13:12.000000000", "false"},
		{"2", "2024-01-14 15:13:12.123000000", "false"}},
		"ts")
	assertTableColumns(t, tableName, [][]string{
		{"i", "Nullable(Int32)", ""},
		{"ts", "DateTime64(9, 'UTC')", ""},
		{"_fivetran_synced", "DateTime64(9, 'UTC')", ""},
		{"_fivetran_deleted", "Bool", ""}})
}

func TestNaiveDateTimePK(t *testing.T) {
	fileName := "input_naive_datetime_pk.json"
	tableName := "naive_datetime_pk"
	startServer(t)
	runSDKTestCommand(t, fileName)
	assertTableRowsWithPKColumns(t, tableName, [][]string{
		{"144", "2022-06-01 18:44:13", "false"}},
		"dt")
	assertTableColumns(t, tableName, [][]string{
		{"i", "Nullable(Int32)", ""},
		{"dt", "DateTime64(0, 'UTC')", ""},
		{"_fivetran_synced", "DateTime64(9, 'UTC')", ""},
		{"_fivetran_deleted", "Bool", ""}})
}

func TestNaiveDatePK(t *testing.T) {
	fileName := "input_naive_date_pk.json"
	tableName := "naive_date_pk"
	startServer(t)
	runSDKTestCommand(t, fileName)
	assertTableRowsWithPKColumns(t, tableName, [][]string{
		{"144", "2022-06-01", "false"}},
		"d")
	assertTableColumns(t, tableName, [][]string{
		{"i", "Nullable(Int32)", ""},
		{"d", "Date32", ""},
		{"_fivetran_synced", "DateTime64(9, 'UTC')", ""},
		{"_fivetran_deleted", "Bool", ""}})
}

func TestCompositeFloatPK(t *testing.T) {
	fileName := "input_composite_floats_pk.json"
	tableName := "composite_floats_pk"
	startServer(t)
	runSDKTestCommand(t, fileName)
	assertTableRowsWithPKColumns(t, tableName, [][]string{
		// sent as 12.30, 5.0 and 1.0: the update should find the row even though ClickHouse formats them differently
		{"77", "12.3", "5", "1", "false"},
		{"144", "300.3", "3.3", "4.4", "false"}},
		"dec, f32, f64")
	assertTableColumns(t, tableName, [][]string{
		{"i", "Nullable(Int32)", ""},
		{"dec", "Decimal(10, 4)", ""},
		{"f32", "Float32", ""},
		{"f64", "Float64", ""},
		{"_fivetran_synced", "DateTime64(9, 'UTC')", ""},
		{"_fivetran_deleted", "Bool", ""}})
}

func TestStringPK(t *testing.T) {
	fileName := "input_string_pk.json"
	tableName := "string_pk"
	startServer(t)
	runSDKTestCommand(t, fileName)
	assertTableRowsWithPKColumns(t, tableName, [][]string{
		{"144", "qaz", "false"}},
		"s")
	assertTableColumns(t, tableName, [][]string{
		{"i", "Nullable(Int32)", ""},
		{"s", "String", ""},
		{"_fivetran_synced", "DateTime64(9, 'UTC')", ""},
		{"_fivetran_deleted", "Bool", ""}})
}

// A source connector can define _fivetran_id with its own type instead of the STRING hash that Fivetran adds.
func TestLongFivetranID(t *testing.T) {
	fileName := "input_long_fivetran_id.json"
	tableName := "long_fivetran_id"
	startServer(t)
	runSDKTestCommand(t, fileName)
	assertTableRowsWithFivetranID(t, tableName, [][]string{
		{"2", "updated", "false"},
		{"9007199254740993", "qaz", "false"}})
	assertTableColumns(t, tableName, [][]string{
		{"_fivetran_id", "Int64", ""},
		{"s", "Nullable(String)", ""},
		{"_fivetran_synced", "DateTime64(9, 'UTC')", ""},
		{"_fivetran_deleted", "Bool", ""}})
}

func TestCompositePKWithBoolean(t *testing.T) {
	fileName := "input_composite_pk_with_boolean.json"
	tableName := "composite_pk_with_boolean"
	startServer(t)
	runSDKTestCommand(t, fileName)
	assertTableRowsWithPKColumns(t, tableName, [][]string{
		{"144", "3", "true", "false"}}, "l, b")
	assertTableColumns(t, tableName, [][]string{
		{"i", "Nullable(Int32)", ""},
		{"l", "Int64", ""},
		{"b", "Bool", ""},
		{"_fivetran_synced", "DateTime64(9, 'UTC')", ""},
		{"_fivetran_deleted", "Bool", ""}})
}

func TestNonExistentRecordUpdatesAndDeletes(t *testing.T) {
	fileName := "input_non_existent_updates.json"
	tableName := "non_existent_updates"
	startServer(t)
	runSDKTestCommand(t, fileName)
	assertTableRowsWithPK(t, tableName, [][]string{
		{"1", "\\N", "false"}})
	assertTableColumns(t, tableName, [][]string{
		{"id", "Int32", ""},
		{"name", "Nullable(String)", ""},
		{"_fivetran_synced", "DateTime64(9, 'UTC')", ""},
		{"_fivetran_deleted", "Bool", ""}})
}

func TestSoftTruncateBefore(t *testing.T) {
	fileName := "input_soft_truncate_before.json"
	tableName := "table_to_truncate"
	startServer(t)
	runSDKTestCommand(t, fileName)
	assertTableRowsWithPK(t, tableName, [][]string{
		{"1", "foo", "true"},
		{"2", "bar", "false"},
		{"3", "qaz", "false"}})
	assertTableColumns(t, tableName, [][]string{
		{"id", "Int32", ""},
		{"name", "Nullable(String)", ""},
		{"_fivetran_synced", "DateTime64(9, 'UTC')", ""},
		{"_fivetran_deleted", "Bool", ""}})
}

func TestHardTruncateBefore(t *testing.T) {
	fileName := "input_hard_truncate_before.json"
	tableName := "table_to_truncate"
	startServer(t)
	runSDKTestCommand(t, fileName)
	assertTableRowsWithPK(t, tableName, [][]string{
		{"2", "bar", "false"},
		{"3", "qaz", "false"}})
	assertTableColumns(t, tableName, [][]string{
		{"id", "Int32", ""},
		{"name", "Nullable(String)", ""},
		{"_fivetran_synced", "DateTime64(9, 'UTC')", ""},
		{"_fivetran_deleted", "Bool", ""}})
}

func TestTableNotFound(t *testing.T) {
	fileName := "input_table_not_found.json"
	startServer(t)
	runSDKTestCommand(t, fileName) // verify at least no SDK tester errors
}

func TestChangePK(t *testing.T) {
	fileName := "input_change_pk.json"
	tableName := "change_pk"
	startServer(t)
	runSDKTestCommand(t, fileName)
	assertTableRowsWithPKColumns(t, tableName, [][]string{
		{"1", "200", "foo", "false"},
		{"2", "50", "bar", "false"},
		{"4", "20.5", "qaz", "false"}},
		"id, s")
	assertTableColumns(t, tableName, [][]string{
		{"id", "Int32", ""},
		{"amount", "Nullable(Float32)", ""},
		{"s", "String", ""}, // non-nullable, now a PK
		{"_fivetran_synced", "DateTime64(9, 'UTC')", ""},
		{"_fivetran_deleted", "Bool", ""}})
}

func TestDropPK(t *testing.T) {
	fileName := "input_drop_pk.json"
	tableName := "drop_pk"
	startServer(t)
	runSDKTestCommand(t, fileName)
	assertTableRowsWithPKColumns(t, tableName, [][]string{
		{"1", "200", "foo", "false"},
		{"2", "50", "bar", "false"},
		{"4", "20.5", "qaz", "false"}},
		"id")
	assertTableColumns(t, tableName, [][]string{
		{"id", "Int32", ""},
		{"amount", "Nullable(Float32)", ""},
		{"s", "Nullable(String)", ""}, // was PK, now it is Nullable (as a non-PK column)
		{"_fivetran_synced", "DateTime64(9, 'UTC')", ""},
		{"_fivetran_deleted", "Bool", ""}})
}

func TestChangePKAndAllColumns(t *testing.T) {
	fileName := "input_change_pk_and_all_columns.json"
	tableName := "change_pk_and_all_columns"
	startServer(t)
	runSDKTestCommand(t, fileName)
	assertTableRowsWithPKColumns(t, tableName, [][]string{
		{"1", "foo", "false"},
		{"2", "bar", "false"},
		{"4", "qaz", "false"}},
		"id")
	assertTableColumns(t, tableName, [][]string{
		{"id", "Int32", ""}, // the only PK now
		{"s", "Nullable(String)", ""},
		{"_fivetran_synced", "DateTime64(9, 'UTC')", ""},
		{"_fivetran_deleted", "Bool", ""}})
}

func TestTruncateDateValues(t *testing.T) {
	fileName := "input_truncate_date_values.json"
	tableName := "truncate_date_values"
	startServer(t)
	runSDKTestCommand(t, fileName)
	assertTableRowsWithPK(t, tableName, [][]string{
		{"1", "1900-01-01", "1900-01-01 00:00:00", "1900-01-01 00:00:00.000000000", "false"},
		{"2", "2299-12-31", "2262-04-11 23:47:16", "2262-04-11 23:47:16.000000000", "false"}})
	assertTableColumns(t, tableName, [][]string{
		{"id", "Int32", ""},
		{"d", "Nullable(Date32)", ""},
		{"dt", "Nullable(DateTime64(0, 'UTC'))", ""},
		{"utc", "Nullable(DateTime64(9, 'UTC'))", ""},
		{"_fivetran_synced", "DateTime64(9, 'UTC')", ""},
		{"_fivetran_deleted", "Bool", ""}})
}

func TestLargeInputFile(t *testing.T) {
	t.Skip("Skip large input file test - SDK tester hangs")
	tableName := "input_large_file"
	startServer(t)

	expectedCSV := generateAndWriteInputFile(t, tableName, 150_000)
	runSDKTestCommand(t, fmt.Sprintf("%s.json", tableName))

	dbRecordsCSVStr := runQuery(t, fmt.Sprintf("SELECT * EXCEPT _fivetran_synced FROM "+testSchema+".%s FINAL ORDER BY id FORMAT CSV", tableName))
	assertDatabaseRecordsFailFast(t, expectedCSV, dbRecordsCSVStr)
	assertTableColumns(t, tableName, [][]string{
		{"id", "Int64", ""},
		{"data", "Nullable(String)", ""},
		{"created_at", "Nullable(DateTime64(0, 'UTC'))", ""},
		{"_fivetran_synced", "DateTime64(9, 'UTC')", ""}})
}

func TestHistoryMode(t *testing.T) {
	fileName := "input_history_mode.json"
	tableName := "users"
	startServer(t)
	runSDKTestCommand(t, fileName)
	// Verify table columns include history mode columns
	assertTableColumns(t, tableName, [][]string{
		{"id", "Int32", ""},
		{"name", "Nullable(String)", ""},
		{"status", "Nullable(String)", ""},
		{"_fivetran_synced", "DateTime64(9, 'UTC')", ""},
		{"_fivetran_start", "DateTime64(9, 'UTC')", ""},
		{"_fivetran_end", "Nullable(DateTime64(9, 'UTC'))", ""},
		{"_fivetran_active", "Nullable(Bool)", ""}})

	// Verify that records were inserted with correct history mode tracking
	// Query all columns including history tracking fields
	query := fmt.Sprintf("SELECT id, name, status, _fivetran_start, _fivetran_end, _fivetran_active FROM "+testSchema+".%s FINAL ORDER BY id FORMAT CSV SETTINGS select_sequential_consistency=1", tableName)
	dbRecordsCSVStr := runQuery(t, query)
	assertDatabaseRecords(t, [][]string{
		{"1", "name 1", "TODO", "2025-11-10 20:57:00.000000000", "2025-11-11 20:56:59.999000000", "false"},
		{"1", "name 11", "TODO", "2025-11-11 20:57:00.000000000", "2262-04-11 23:47:16.000000000", "true"},
		{"2", "name 2", "TODO", "2025-11-10 20:57:00.000000000", "2025-11-11 20:56:59.999000000", "false"},
		{"2", "name 22", "TODO", "2025-11-11 20:57:00.000000000", "2262-04-11 23:47:16.000000000", "true"},
		{"3", "name 3", "TODO", "2025-11-10 20:57:00.000000000", "2262-04-11 23:47:16.000000000", "true"},
		{"4", "name 4", "TODO", "2025-11-10 20:57:00.000000000", "2262-04-11 23:47:16.000000000", "true"},
		{"5", "name 5", "TODO", "2025-11-10 20:57:00.000000000", "2262-04-11 23:47:16.000000000", "true"}}, dbRecordsCSVStr)
}

func TestHistoryModeDelete(t *testing.T) {
	fileName := "input_history_mode_delete.json"
	tableName := "users_del"
	startServer(t)
	runSDKTestCommand(t, fileName)
	// delete files close the active version at the operation time; id 9 does not exist and is ignored
	query := fmt.Sprintf("SELECT id, name, status, _fivetran_start, _fivetran_end, _fivetran_active FROM "+testSchema+".%s FINAL ORDER BY id, _fivetran_start FORMAT CSV SETTINGS select_sequential_consistency=1", tableName)
	dbRecordsCSVStr := runQuery(t, query)
	assertDatabaseRecords(t, [][]string{
		{"1", "name 1", "TODO", "2025-11-10 20:57:00.000000000", "2025-11-11 20:56:59.999000000", "false"},
		{"1", "name 11", "TODO", "2025-11-11 20:57:00.000000000", "2262-04-11 23:47:16.000000000", "true"},
		{"2", "name 2", "TODO", "2025-11-10 20:57:00.000000000", "2025-11-12 20:57:00.000000000", "false"},
		{"3", "name 3", "TODO", "2025-11-10 20:57:00.000000000", "2025-11-12 20:57:00.000000000", "false"},
		{"4", "name 4", "TODO", "2025-11-10 20:57:00.000000000", "2262-04-11 23:47:16.000000000", "true"},
		{"5", "name 5", "TODO", "2025-11-10 20:57:00.000000000", "2262-04-11 23:47:16.000000000", "true"}}, dbRecordsCSVStr)
	query = fmt.Sprintf("SELECT count() FROM system.tables WHERE database = '%s' AND name LIKE '%s%%fivetran_tmp%%' FORMAT CSV", testSchema, tableName)
	require.Equal(t, "0\n", runQuery(t, query), "staging tables left behind")
}

func TestSchemaMigrationsDDL(t *testing.T) {
	fileName := "schema_migrations_input_ddl.json"
	tableName := "transaction"
	startServer(t)
	runSDKTestCommand(t, fileName)
	// After DDL migrations: add_column (operation_time UTC_DATETIME), change_column_data_type (amount DOUBLE->FLOAT), drop_column (desc)
	assertTableColumns(t, tableName, [][]string{
		{"id", "Int32", ""},
		{"amount", "Nullable(Float32)", ""},
		{"_fivetran_synced", "DateTime64(9, 'UTC')", ""},
		{"_fivetran_deleted", "Bool", ""},
		{"operation_time", "Nullable(DateTime64(9, 'UTC'))", ""}})

	// Verify data: amounts were cast from Float64 to Float32, desc column was dropped, operation_time is NULL (added without default)
	query := "SELECT * EXCEPT _fivetran_synced FROM " + testSchema + ".transaction FINAL ORDER BY id FORMAT CSV SETTINGS select_sequential_consistency=1"
	dbRecordsCSVStr := runQuery(t, query)
	assertDatabaseRecords(t, [][]string{
		{"1", "100.45", "false", "\\N"},
		{"2", "150.33", "false", "\\N"},
		{"3", "150.33", "false", "\\N"},
		{"4", "150.33", "false", "\\N"},
		{"10", "200", "false", "\\N"},
		{"20", "50", "false", "\\N"},
	}, dbRecordsCSVStr)
}

func TestSchemaMigrationsDML(t *testing.T) {
	fileName := "schema_migrations_input_dml.json"
	startServer(t)
	runSDKTestCommand(t, fileName)

	// Verify transaction table after: copy_column(desc->desc_detailed), update_column_value(amount=202.57),
	// add_column_with_default_value(operation_time), set_column_to_null(desc), rename_column(amount->amount_renamed)
	// Note: dynamically added columns (desc_detailed, operation_time) appear after _fivetran_synced
	assertTableColumns(t, "transaction", [][]string{
		{"id", "Int32", ""},
		{"amount_renamed", "Nullable(Float64)", ""},
		{"desc", "Nullable(String)", ""},
		{"_fivetran_synced", "DateTime64(9, 'UTC')", ""},
		{"_fivetran_deleted", "Bool", ""},
		{"desc_detailed", "Nullable(String)", ""},
		{"operation_time", "Nullable(DateTime64(9, 'UTC'))", ""}})

	// Verify data: amount_renamed should be 202.57, desc should be NULL, desc_detailed should have original values.
	// operation_time checks the Option-B path in handleUpdateColumnValue: a second schema_migration batch
	// updates it to "2024-01-15T10:30:00.123Z", which must land as 2024-01-15 10:30:00.123000000 in
	// DateTime64(9, 'UTC') — proving the ISO literal was pre-converted to nanoseconds (not passed raw).
	query := "SELECT id, amount_renamed, desc, desc_detailed, operation_time FROM " + testSchema + ".transaction FINAL ORDER BY id FORMAT CSV SETTINGS select_sequential_consistency=1"
	dbRecordsCSVStr := runQuery(t, query)
	assertDatabaseRecords(t, [][]string{
		{"1", "202.57", "\\N", "\\N", "2024-01-15 10:30:00.123000000"},
		{"2", "202.57", "\\N", "two", "2024-01-15 10:30:00.123000000"},
		{"3", "202.57", "\\N", "two", "2024-01-15 10:30:00.123000000"},
		{"4", "202.57", "\\N", "two", "2024-01-15 10:30:00.123000000"},
		{"10", "202.57", "\\N", "three", "2024-01-15 10:30:00.123000000"},
		{"20", "202.57", "\\N", "money", "2024-01-15 10:30:00.123000000"},
	}, dbRecordsCSVStr)

	// Verify transaction_renamed exists (was transaction_new, copied from transaction before rename, then table-renamed)
	// Note: column is still "amount" because copy_table happened before rename_column
	assertTableColumns(t, "transaction_renamed", [][]string{
		{"id", "Int32", ""},
		{"amount", "Nullable(Float64)", ""},
		{"desc", "Nullable(String)", ""},
		{"_fivetran_synced", "DateTime64(9, 'UTC')", ""},
		{"_fivetran_deleted", "Bool", ""},
		{"desc_detailed", "Nullable(String)", ""},
		{"operation_time", "Nullable(DateTime64(9, 'UTC'))", ""}})

	// Verify transaction_renamed data: copy_table runs AFTER copy_column, update_column_value,
	// add_column_with_default_value, and set_column_to_null, but BEFORE rename_column and the
	// second schema_migration batch that updates operation_time.
	query = "SELECT id, amount, desc, desc_detailed, operation_time FROM " + testSchema + ".transaction_renamed FINAL ORDER BY id FORMAT CSV SETTINGS select_sequential_consistency=1"
	dbRecordsCSVStr = runQuery(t, query)
	assertDatabaseRecords(t, [][]string{
		{"1", "202.57", "\\N", "\\N", "2005-05-28 20:57:00.000000000"},
		{"2", "202.57", "\\N", "two", "2005-05-28 20:57:00.000000000"},
		{"3", "202.57", "\\N", "two", "2005-05-28 20:57:00.000000000"},
		{"4", "202.57", "\\N", "two", "2005-05-28 20:57:00.000000000"},
		{"10", "202.57", "\\N", "three", "2005-05-28 20:57:00.000000000"},
		{"20", "202.57", "\\N", "money", "2005-05-28 20:57:00.000000000"},
	}, dbRecordsCSVStr)

	// Verify transaction_drop was dropped
	query = "SELECT count() FROM system.tables WHERE database = '" + testSchema + "' AND name = 'transaction_drop' FORMAT CSV"
	result := runQuery(t, query)
	require.Contains(t, result, "0")
}

func TestSchemaMigrationsSyncModes(t *testing.T) {
	fileName := "schema_migrations_input_sync_modes.json"
	startServer(t)
	runSDKTestCommand(t, fileName)

	// Verify transaction_history table: desc dropped in history mode, article + next_review added in history mode
	// (both appended at end in declaration order). desc column is preserved (not physically dropped) per the
	// spec — historical values are maintained. next_review is a UTC_DATETIME default and exercises the
	// MigrateAddColumnInHistoryMode bug-fix path where the ISO default must be pre-converted to nanoseconds.
	assertTableColumns(t, "transaction_history", [][]string{
		{"id", "Int32", ""},
		{"amount", "Nullable(Float64)", ""},
		{"desc", "Nullable(String)", ""},
		{"_fivetran_synced", "DateTime64(9, 'UTC')", ""},
		{"_fivetran_start", "DateTime64(9, 'UTC')", ""},
		{"_fivetran_end", "Nullable(DateTime64(9, 'UTC'))", ""},
		{"_fivetran_active", "Nullable(Bool)", ""},
		{"article", "Nullable(String)", ""},
		{"next_review", "Nullable(DateTime64(9, 'UTC'))", ""}})

	// Verify transaction table was converted to history mode (soft_delete -> history)
	assertTableColumns(t, "transaction", [][]string{
		{"id", "Int32", ""},
		{"amount", "Nullable(Float64)", ""},
		{"desc", "Nullable(String)", ""},
		{"_fivetran_synced", "DateTime64(9, 'UTC')", ""},
		{"_fivetran_start", "DateTime64(9, 'UTC')", ""},
		{"_fivetran_end", "Nullable(DateTime64(9, 'UTC'))", ""},
		{"_fivetran_active", "Nullable(Bool)", ""}})

	// Verify new_transaction_history was converted to soft-delete mode (history -> soft_delete)
	assertTableColumns(t, "new_transaction_history", [][]string{
		{"id", "Int32", ""},
		{"amount", "Nullable(Float64)", ""},
		{"desc", "Nullable(String)", ""},
		{"_fivetran_synced", "DateTime64(9, 'UTC')", ""},
		{"_fivetran_deleted", "Bool", ""}})

	// Verify transaction data after soft_delete(id=20) + migrate_soft_delete_to_history
	query := "SELECT id, amount, desc, _fivetran_active FROM " + testSchema + ".transaction FINAL ORDER BY id FORMAT CSV SETTINGS select_sequential_consistency=1"
	dbRecordsCSVStr := runQuery(t, query)
	assertDatabaseRecords(t, [][]string{
		{"1", "100.45", "\\N", "true"},
		{"2", "150.33", "two", "true"},
		{"3", "150.33", "two", "true"},
		{"4", "150.33", "two", "true"},
		{"10", "200", "three", "true"},
		{"20", "50", "money", "false"},
	}, dbRecordsCSVStr)

	// Verify new_transaction_history data: converted from history back to soft-delete with the
	// default keep_deleted_rows=false (the SDK tester does not expose keep_deleted_rows, so the
	// proto's optional bool stays at false on the wire).
	query = "SELECT id, amount, _fivetran_deleted FROM " + testSchema + ".new_transaction_history FINAL ORDER BY id FORMAT CSV SETTINGS select_sequential_consistency=1"
	dbRecordsCSVStr = runQuery(t, query)
	assertDatabaseRecords(t, [][]string{
		{"1", "100.45", "false"},
		{"2", "150.33", "false"},
		{"3", "150.33", "false"},
		{"4", "150.33", "false"},
		{"10", "200", "false"},
	}, dbRecordsCSVStr)

	// Verify transaction_history data: history rows with article + next_review added and desc dropped.
	// All migrations use the same operation_timestamp, so this assertion ensures composability: active
	// rows at that timestamp receive the latest defaults for every chained migration (article +
	// next_review) and have desc nulled. next_review specifically proves the history-mode add-column
	// path converts UTC_DATETIME defaults to nanoseconds rather than forwarding the raw ISO string —
	// the CSV format "2024-01-15 10:30:00.123000000" is what DateTime64(9,'UTC') prints for the
	// nanosecond-epoch value of "2024-01-15T10:30:00.123Z".
	query = "SELECT id, amount, desc, article, next_review, _fivetran_active FROM " + testSchema + ".transaction_history FINAL ORDER BY id, _fivetran_start FORMAT CSV SETTINGS select_sequential_consistency=1"
	dbRecordsCSVStr = runQuery(t, query)
	assertDatabaseRecords(t, [][]string{
		{"1", "100.45", "\\N", "\\N", "\\N", "false"},
		{"1", "100.45", "\\N", "Ordered article", "2024-01-15 10:30:00.123000000", "true"},
		{"2", "150.33", "two", "\\N", "\\N", "false"},
		{"2", "150.33", "\\N", "Ordered article", "2024-01-15 10:30:00.123000000", "true"},
		{"3", "150.33", "two", "\\N", "\\N", "false"},
		{"3", "150.33", "\\N", "Ordered article", "2024-01-15 10:30:00.123000000", "true"},
		{"4", "150.33", "two", "\\N", "\\N", "false"},
		{"4", "150.33", "\\N", "Ordered article", "2024-01-15 10:30:00.123000000", "true"},
		{"10", "200", "three", "\\N", "\\N", "false"},
		{"10", "100", "three", "\\N", "\\N", "false"},
		{"10", "100", "\\N", "Ordered article", "2024-01-15 10:30:00.123000000", "true"},
		{"20", "50", "money", "\\N", "\\N", "false"},
		{"20", "50", "\\N", "Ordered article", "2024-01-15 10:30:00.123000000", "true"},
	}, dbRecordsCSVStr)
}

// TestSchemaMigrationsAddColumnInHistoryModeEmptyTable exercises the empty-table branch of
// MigrateAddColumnInHistoryMode. The Schema Migration Helper spec says the migration "can be
// skipped as there are no records to maintain history for" when the target is empty — but
// that short-circuit applies only to the history-tracking steps (INSERT new active versions,
// close old rows). The ALTER TABLE ADD COLUMN itself must still run
func TestSchemaMigrationsAddColumnInHistoryModeEmptyTable(t *testing.T) {
	fileName := "schema_migrations_input_empty_history_add_column.json"
	tableName := "empty_history_table"
	startServer(t)
	runSDKTestCommand(t, fileName)

	// The new column (`article`) must exist in the final schema.
	assertTableColumns(t, tableName, [][]string{
		{"id", "Int32", ""},
		{"amount", "Nullable(Float64)", ""},
		{"_fivetran_synced", "DateTime64(9, 'UTC')", ""},
		{"_fivetran_start", "DateTime64(9, 'UTC')", ""},
		{"_fivetran_end", "Nullable(DateTime64(9, 'UTC'))", ""},
		{"_fivetran_active", "Nullable(Bool)", ""},
		{"article", "Nullable(String)", ""}})
}

// TestSchemaMigrationsCopyTableRetry exercises the re-send branch of COPY_TABLE.
// ClickHouse's CREATE TABLE ... AS ... only clones structure, so MigrateCopyTable
// has to follow with INSERT ... SELECT ... FINAL — the pair is not atomic, and
// without a pre-drop of the target a second copy_table request with the same
// to_table would hit "Table already exists".
func TestSchemaMigrationsCopyTableRetry(t *testing.T) {
	fileName := "schema_migrations_input_copy_table_retry.json"
	startServer(t)
	runSDKTestCommand(t, fileName)

	assertTableColumns(t, "copy_table_retry_copy", [][]string{
		{"id", "Int32", ""},
		{"amount", "Nullable(Float64)", ""},
		{"_fivetran_synced", "DateTime64(9, 'UTC')", ""},
		{"_fivetran_deleted", "Bool", ""}})

	query := "SELECT id, amount FROM " + testSchema + ".copy_table_retry_copy FINAL ORDER BY id FORMAT CSV SETTINGS select_sequential_consistency=1"
	dbRecordsCSVStr := runQuery(t, query)
	assertDatabaseRecords(t, [][]string{
		{"1", "100.45"},
		{"2", "150.33"},
		{"3", "200"},
	}, dbRecordsCSVStr)
}

// TestSchemaMigrationsAddColumnWithDefaultValueExists exercises the re-send branch of
// ADD_COLUMN_WITH_DEFAULT_VALUE. The Schema Migration Helper spec (Note 2 under that
// migration) says Fivetran may re-send the request after the column already exists, in
// which case the destination must skip the ADD COLUMN step but still execute the UPDATE
// to set the default on every row.
func TestSchemaMigrationsAddColumnWithDefaultValueExists(t *testing.T) {
	fileName := "schema_migrations_input_add_column_default_exists.json"
	tableName := "add_col_default_exists"
	startServer(t)
	runSDKTestCommand(t, fileName)

	// ADD COLUMN appends — the re-sent migration must not have caused a duplicate.
	assertTableColumns(t, tableName, [][]string{
		{"id", "Int32", ""},
		{"amount", "Nullable(Float64)", ""},
		{"_fivetran_synced", "DateTime64(9, 'UTC')", ""},
		{"_fivetran_deleted", "Bool", ""},
		{"note", "Nullable(String)", ""}})

	// Every row must carry the *second* default — proves the UPDATE step ran on the
	// second call even though the ADD was a no-op.
	query := "SELECT id, amount, note FROM " + testSchema + ".add_col_default_exists FINAL ORDER BY id FORMAT CSV SETTINGS select_sequential_consistency=1"
	dbRecordsCSVStr := runQuery(t, query)
	assertDatabaseRecords(t, [][]string{
		{"1", "100.45", "second-default"},
		{"2", "150.33", "second-default"},
		{"3", "200", "second-default"},
	}, dbRecordsCSVStr)
}

// fail on the first mismatch, to prevent long console output
func assertDatabaseRecordsFailFast(t *testing.T, expectedRecords [][]string, dbRecordsCSVStr string) {
	csvReader := csv.NewReader(strings.NewReader(dbRecordsCSVStr))
	for _, expected := range expectedRecords {
		dbRecord, _ := csvReader.Read()
		require.Equal(t, expected, dbRecord)
	}
}

func assertDatabaseRecords(t *testing.T, expectedRecords [][]string, dbRecordsCSVStr string) {
	dbRecords, err := csv.NewReader(strings.NewReader(dbRecordsCSVStr)).ReadAll()
	require.NoError(t, err)
	require.Equal(t, expectedRecords, dbRecords)
}

func assertTableRowsWithPK(t *testing.T, tableName string, expectedOutput [][]string) {
	query := fmt.Sprintf("SELECT * EXCEPT _fivetran_synced FROM "+testSchema+".%s FINAL ORDER BY id FORMAT CSV SETTINGS select_sequential_consistency=1", tableName)
	dbRecordsCSVStr := runQuery(t, query)
	assertDatabaseRecords(t, expectedOutput, dbRecordsCSVStr)
}

func assertTableRowsWithPKColumns(t *testing.T, tableName string, expectedOutput [][]string, pkCol string) {
	query := fmt.Sprintf("SELECT * EXCEPT _fivetran_synced FROM "+testSchema+".%s FINAL ORDER BY %s FORMAT CSV SETTINGS select_sequential_consistency=1", tableName, pkCol)
	dbRecordsCSVStr := runQuery(t, query)
	assertDatabaseRecords(t, expectedOutput, dbRecordsCSVStr)
}

func assertTableRowsWithFivetranID(t *testing.T, tableName string, expectedOutput [][]string) {
	query := fmt.Sprintf("SELECT * EXCEPT _fivetran_synced FROM "+testSchema+".%s FINAL ORDER BY _fivetran_id FORMAT CSV SETTINGS select_sequential_consistency=1", tableName)
	dbRecordsCSVStr := runQuery(t, query)
	assertDatabaseRecords(t, expectedOutput, dbRecordsCSVStr)
}

func assertTableColumns(t *testing.T, tableName string, expectedOutput [][]string) {
	query := fmt.Sprintf("SELECT name, type, comment FROM system.columns WHERE database = '"+testSchema+"' AND table = '%s' FORMAT CSV", tableName)
	dbRecordsCSVStr := runQuery(t, query)
	assertDatabaseRecords(t, expectedOutput, dbRecordsCSVStr)
}

type TableDefinitionColumns struct {
	ID        string `json:"id"`
	Data      string `json:"data,omitempty"`
	CreatedAt string `json:"created_at,omitempty"`
}

type TableDefinition struct {
	Columns    TableDefinitionColumns `json:"columns"`
	PrimaryKey []string               `json:"primary_key"`
}

type Row struct {
	ID              uint    `json:"id"`
	Data            *string `json:"data,omitempty"`
	CreatedAt       *string `json:"created_at,omitempty"`
	FivetranDeleted *bool   `json:"_fivetran_deleted,omitempty"`
}

type Operation struct {
	Upsert map[string][]Row `json:"upsert,omitempty"`
	Update map[string][]Row `json:"update,omitempty"`
	Delete map[string][]Row `json:"delete,omitempty"`
}

type InputFile struct {
	CreateTable   map[string]TableDefinition `json:"create_table"`
	DescribeTable []string                   `json:"describe_table"`
	Ops           []Operation                `json:"ops"`
}

func generateAndWriteInputFile(t *testing.T, tableName string, n uint) [][]string {
	rows := make([]Row, n)
	updateRows := make([]Row, n/20)
	deleteRows := make([]Row, n/50)
	assertRows := make([][]string, n) // should exactly match ClickHouse CSV format output after input.json is processed
	createdAt := time.Date(2021, 2, 15, 14, 13, 12, 0, time.UTC)
	for i := range n {
		rowCreatedAt := createdAt.Add(time.Duration(i) * time.Second)
		createdAtStr := rowCreatedAt.Format("2006-01-02T15:04:05")
		data := fmt.Sprintf("original for %d", i)
		row := Row{ID: i, Data: &data, CreatedAt: &createdAtStr}
		rows[i] = row
		// id, data, created_at, _fivetran_deleted
		assertRows[i] = make([]string, 4)
		assertRows[i][0] = fmt.Sprintf("%d", row.ID)
		assertRows[i][1] = *row.Data
		assertRows[i][2] = rowCreatedAt.Format("2006-01-02 15:04:05") // ClickHouse "simple" format (no T)
		assertRows[i][3] = "false"
		if i%20 == 0 {
			j := i / 20
			updatedData := fmt.Sprintf("updated for %d", i)
			updateRows[j] = Row{ID: row.ID, Data: &updatedData}
			assertRows[i][1] = updatedData
		}
		if i%50 == 0 {
			j := i / 50
			deleteRows[j] = Row{ID: row.ID}
			assertRows[i][3] = "true"
		}
	}
	cwd := getProjectRootDir(t)
	inputFile := InputFile{
		CreateTable: map[string]TableDefinition{
			tableName: {
				Columns:    TableDefinitionColumns{ID: "LONG", Data: "STRING", CreatedAt: "NAIVE_DATETIME"},
				PrimaryKey: []string{"id"},
			},
		},
		DescribeTable: []string{tableName},
		Ops: []Operation{
			{Upsert: map[string][]Row{tableName: rows}},
			{Update: map[string][]Row{tableName: updateRows}},
			{Delete: map[string][]Row{tableName: deleteRows}},
		},
	}
	content, err := json.Marshal(inputFile)
	require.NoError(t, err)
	err = os.WriteFile(fmt.Sprintf("%s/sdk_tests/%s.json", cwd, tableName), content, 0644)
	require.NoError(t, err)
	return assertRows
}

const dialTimeout = 10 * time.Millisecond
const maxDialRetries = 300

// Unique per test process: CI runs share one ClickHouse Cloud service and would otherwise drop each other's database.
// The 13-digit epoch-millis timestamp is required by the shared instance's hourly cleanup
// (ClickHouse/integrations and ClickHouse/connectors), which drops databases without one immediately
// and databases with one only after they are 3 hours old.
var testSchema = fmt.Sprintf("tester_%d_%s", time.Now().UnixMilli(), uuid.New().String()[:8])

var projectRootDir atomic.Value
var configMap atomic.Value
var connConfig atomic.Value

func TestMain(m *testing.M) {
	code := m.Run()
	if conf, ok := connConfig.Load().(*config.Config); ok {
		query := "DROP DATABASE IF EXISTS " + testSchema + " SYNC"
		out, err := exec.Command("docker", clickHouseClientArgs(conf, query)...).CombinedOutput() //nolint:noctx
		if err != nil {
			fmt.Printf("Failed to drop database %s: %v: %s\n", testSchema, err, out)
		}
	}
	os.Exit(code)
}

func startServer(t *testing.T) {
	if isPortReady(t, *flags.Port) {
		t.Log("ClickHouse destination is already running")

		return
	}

	go cmd.StartServer()

	t.Log("Waiting for the ClickHouse destination to be ready...")
	waitPortIsReady(t, *flags.Port)
}

func getProjectRootDir(t *testing.T) string {
	if projectRootDir.Load() != nil {
		return projectRootDir.Load().(string)
	}

	cwd, err := os.Getwd()
	require.NoError(t, err)

	var result string
	// CLI vs IDE test run
	if strings.HasSuffix(cwd, "/destination") {
		result = cwd[:len(cwd)-12]
	}

	t.Logf("Project root dir: %s", result)

	projectRootDir.Store(result)
	return result
}

func readConfigMap(t *testing.T) map[string]string {
	if configMap.Load() != nil {
		return configMap.Load().(map[string]string)
	}
	rootDir := getProjectRootDir(t)
	configBytes, err := os.ReadFile(fmt.Sprintf("%s/sdk_tests/configuration.json", rootDir))
	require.NoError(t, err,
		"copy the default configuration first: cp sdk_tests/default_configuration.json sdk_tests/configuration.json")
	m := make(map[string]string)
	err = json.Unmarshal(configBytes, &m)
	require.NoError(t, err)
	configMap.Store(m)
	return m
}

func readConfig(t *testing.T) *config.Config {
	if connConfig.Load() != nil {
		return connConfig.Load().(*config.Config)
	}
	m := readConfigMap(t)
	res, err := config.Parse(m)
	require.NoError(t, err)
	connConfig.Store(res)
	return res
}

func clickHouseClientArgs(conf *config.Config, query string) []string {
	cmdArgs := []string{
		"exec", "fivetran-destination-clickhouse-server",
		"clickhouse-client", "--query", query,
		"--host", conf.Host,
		"--port", fmt.Sprint(conf.Port),
		"--user", conf.Username,
		"--password", conf.Password,
	}
	if !conf.Local {
		cmdArgs = append(cmdArgs, "--secure")
	}
	return cmdArgs
}

func runQuery(t *testing.T, query string) string {
	t.Logf("Running ClickHouse query: %s", query)

	conf := readConfig(t)
	if !conf.Local {
		return runQueryOverHTTPS(t, conf, query)
	}
	command := exec.CommandContext(t.Context(), "docker", clickHouseClientArgs(conf, query)...)
	out, err := command.Output()
	var exitError *exec.ExitError
	if errors.As(err, &exitError) {
		t.Logf("%s", string(exitError.Stderr))
		t.FailNow()
	}
	require.NoError(t, err)
	return string(out)
}

// runQueryOverHTTPS is used against ClickHouse Cloud, where there is no local clickhouse-client container.
// The HTTPS interface returns the same FORMAT CSV text as clickhouse-client.
func runQueryOverHTTPS(t *testing.T, conf *config.Config, query string) string {
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, fmt.Sprintf("https://%s:8443/", conf.Host), strings.NewReader(query))
	require.NoError(t, err)
	req.Header.Set("X-ClickHouse-User", conf.Username)
	req.Header.Set("X-ClickHouse-Key", conf.Password)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close() //nolint:errcheck
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode, "query failed: %s", string(body))
	return string(body)
}

func isPortReady(t *testing.T, port uint) (isOpen bool) {
	address := net.JoinHostPort("localhost", fmt.Sprintf("%d", port))
	dialer := net.Dialer{Timeout: dialTimeout}
	conn, _ := dialer.DialContext(t.Context(), "tcp", address)
	if conn != nil {
		err := conn.Close()
		require.NoError(t, err)
		return true
	}
	return false
}

func waitPortIsReady(t *testing.T, port uint) {
	count := 0
	for count < maxDialRetries {
		count++

		t.Logf("Checking if port %d is ready (attempt %d/%d)...", port, count, maxDialRetries)
		if isPortReady(t, port) {
			return
		}
	}
	t.Fatalf("Port is not ready after %d retries", maxDialRetries)
}

func runSDKTestCommand(t *testing.T, inputFileName string) {
	runQuery(t, "DROP DATABASE IF EXISTS "+testSchema+" SYNC")
	runQuery(t, "CREATE DATABASE IF NOT EXISTS "+testSchema)
	projectRootDir := getProjectRootDir(t)

	command := exec.CommandContext(t.Context(), "make", "sdk-test")
	command.Dir = projectRootDir
	command.Env = os.Environ()
	command.Env = append(command.Env, fmt.Sprintf("TEST_ARGS=--input-file=%s --schema-name=%s", inputFileName, testSchema))

	t.Logf("Running SDK tester command %s", command.String())
	_, err := command.Output()

	var exitError *exec.ExitError
	if errors.As(err, &exitError) {
		t.Error(string(exitError.Stderr))
	}
	require.NoError(t, err)
}

// TestUserFriendlyConnectionFailureMessage drives the gRPC handler with a
// destination configuration pointing at a non-existent ClickHouse instance and
// verifies that the resulting Task.Message contains both the friendly headline
// and the underlying technical details
func TestUserFriendlyConnectionFailureMessage(t *testing.T) {
	// Discover a port we know nothing is listening on: bind to :0 so the kernel
	// allocates a free ephemeral port, capture it, then close the listener.
	// More reliable than hard-coding a port (which may be in use on some
	// dev/CI machines) and produces a deterministic "connection refused".
	var lc net.ListenConfig
	listener, err := lc.Listen(context.Background(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)
	unusedPort := listener.Addr().(*net.TCPAddr).Port
	require.NoError(t, listener.Close())

	prevMaxRetries := *flags.MaxRetries
	prevDelay := *flags.InitialRetryDelayMilliseconds
	*flags.MaxRetries = 1
	*flags.InitialRetryDelayMilliseconds = 1
	defer func() {
		*flags.MaxRetries = prevMaxRetries
		*flags.InitialRetryDelayMilliseconds = prevDelay
	}()

	s := &service.Server{}
	resp, err := s.DescribeTable(context.Background(), &pb.DescribeTableRequest{
		Configuration: map[string]string{
			"host":     "127.0.0.1",
			"port":     fmt.Sprint(unusedPort),
			"username": "default",
			"local":    "true",
		},
		SchemaName: "any_schema",
		TableName:  "any_table",
	})
	require.NoError(t, err)

	task := resp.GetTask()
	require.NotNil(t, task, "expected DescribeTable to return a Task on connection failure, got: %+v", resp)

	msg := task.GetMessage()
	t.Logf("Task message: %s", msg)

	assert.True(t, strings.HasPrefix(msg, "Failed to describe table `any_schema`.`any_table`: Could not reach the ClickHouse service."),
		"missing operation/headline prefix; got: %q", msg)
	assert.Contains(t, msg, "Verify the ClickHouse Cloud service is running and reachable",
		"missing actionable hint; got: %q", msg)
	assert.Contains(t, msg, "Technical details:",
		"missing technical details section; got: %q", msg)
	assert.Contains(t, msg, "ClickHouse connection error",
		"missing original sentinel string; got: %q", msg)
	assert.Contains(t, msg, "ping failed after",
		"missing retry context from technical details; got: %q", msg)
}
