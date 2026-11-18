// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

package databricks

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"maps"
	"strings"
	"sync/atomic"

	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"

	dbsqlctx "github.com/databricks/databricks-sql-go/driverctx"
	dbsqlerr "github.com/databricks/databricks-sql-go/errors"
	dbsqlrows "github.com/databricks/databricks-sql-go/rows"
)

type statementImpl struct {
	conn     *connectionImpl
	query    string
	prepared *sql.Stmt

	// Query tag overrides for this statement, layered over the connection defaults
	queryTags map[string]string

	// Server query id of the last execution; always a string.
	lastQueryID atomic.Value
}

// withQueryIDCapture returns ctx with a callback that records the server query id on the
// statement, so it can be read back through OptionLastQueryID.
func (s *statementImpl) withQueryIDCapture(ctx context.Context) context.Context {
	s.lastQueryID.Store("")
	return dbsqlctx.NewContextWithQueryIdCallback(ctx, func(id string) {
		s.lastQueryID.Store(id)
	})
}

// sqlStateStatuses maps the SQLSTATEs that identify a missing or existing object to ADBC statuses.
var sqlStateStatuses = map[string]adbc.Status{
	"42P01": adbc.StatusNotFound,        // TABLE_OR_VIEW_NOT_FOUND
	"42704": adbc.StatusNotFound,        // SCHEMA_NOT_FOUND, NO_SUCH_CATALOG_EXCEPTION
	"42883": adbc.StatusNotFound,        // UNRESOLVED_ROUTINE
	"42P07": adbc.StatusAlreadyExists,   // TABLE_OR_VIEW_ALREADY_EXISTS
	"42703": adbc.StatusInvalidArgument, // UNRESOLVED_COLUMN
}

// errorWithSQLState builds the error for a failed operation as "<action>: <cause>". It copies the
// SQLSTATE of the underlying execution error and maps known SQLSTATEs to their ADBC status.
func errorWithSQLState(code adbc.Status, action string, cause error) adbc.Error {
	e := adbc.Error{Code: code, Msg: fmt.Sprintf("%s: %v", action, cause)}
	var execErr dbsqlerr.DBExecutionError
	for errors.As(cause, &execErr) {
		if sqlState := execErr.SqlState(); sqlState != "" {
			copy(e.SqlState[:], sqlState)
			if status, ok := sqlStateStatuses[sqlState]; ok {
				e.Code = status
			}
			return e
		}
		cause = errors.Unwrap(execErr)
	}
	return e
}

// lostSessionMarkers are the Thrift and error-class forms of a session or operation the server no
// longer knows, as after a cluster restart:
// https://docs.databricks.com/aws/en/error-messages/invalid-handle-error-class
var lostSessionMarkers = []string{"Invalid SessionHandle", "Invalid OperationHandle", "[INVALID_HANDLE.SESSION_"}

// sqlStateConnectionDoesNotExist tells the caller to replace the connection: the server lost its
// session, so every later query on it fails the same way.
const sqlStateConnectionDoesNotExist = "08003"

func isLostSession(err error) bool {
	msg := err.Error()
	for _, marker := range lostSessionMarkers {
		if strings.Contains(msg, marker) {
			return true
		}
	}
	return false
}

func classifyError(action string, err error) adbc.Error {
	if isLostSession(err) {
		e := adbc.Error{Code: adbc.StatusIO, Msg: fmt.Sprintf("%s: %v", action, err)}
		copy(e.SqlState[:], sqlStateConnectionDoesNotExist)
		return e
	}
	code := adbc.StatusInternal
	var execErr dbsqlerr.DBExecutionError
	var reqErr dbsqlerr.DBRequestError
	var drvErr dbsqlerr.DBDriverError
	switch {
	case errors.Is(err, context.Canceled):
		code = adbc.StatusCancelled
	case errors.Is(err, context.DeadlineExceeded):
		code = adbc.StatusTimeout
	case errors.As(err, &execErr):
		code = adbc.StatusInvalidData
	case errors.As(err, &reqErr) || errors.As(err, &drvErr):
		code = adbc.StatusIO
	}
	return errorWithSQLState(code, action, err)
}

func (s *statementImpl) Close() error {
	if s.conn == nil {
		return adbc.Error{
			Msg:  "statement already closed",
			Code: adbc.StatusInvalidState,
		}
	}
	if s.prepared != nil {
		if err := s.prepared.Close(); err != nil {
			return err
		}
		s.prepared = nil
	}
	s.conn = nil
	return nil
}

func (s *statementImpl) SetOption(key, val string) error {
	if strings.HasPrefix(key, OptionQueryTagPrefix) {
		tagKey := strings.TrimPrefix(key, OptionQueryTagPrefix)
		if tagKey == "" {
			return adbc.Error{
				Code: adbc.StatusInvalidArgument,
				Msg:  fmt.Sprintf("query tag name is required, e.g. '%steam'", OptionQueryTagPrefix),
			}
		}
		if s.queryTags == nil {
			s.queryTags = make(map[string]string)
		}
		s.queryTags[tagKey] = val
		return nil
	}

	return adbc.Error{
		Code: adbc.StatusNotImplemented,
		Msg:  fmt.Sprintf("unsupported statement option: %s", key),
	}
}

func (s *statementImpl) GetOption(key string) (string, error) {
	if key == OptionLastQueryID {
		if id, _ := s.lastQueryID.Load().(string); id != "" {
			return id, nil
		}
		return "", adbc.Error{
			Code: adbc.StatusNotFound,
			Msg:  "no query id: no statement has been executed yet",
		}
	}

	if strings.HasPrefix(key, OptionQueryTagPrefix) {
		tagKey := strings.TrimPrefix(key, OptionQueryTagPrefix)
		if v, ok := s.queryTags[tagKey]; ok {
			return v, nil
		}
		if s.conn != nil {
			if v, ok := s.conn.queryTags[tagKey]; ok {
				return v, nil
			}
		}
		return "", adbc.Error{
			Code: adbc.StatusNotFound,
			Msg:  fmt.Sprintf("query tag not set: %s", tagKey),
		}
	}

	return "", adbc.Error{
		Code: adbc.StatusNotFound,
		Msg:  fmt.Sprintf("unknown statement option: %s", key),
	}
}

// effectiveQueryTags merges the connection defaults with this statement's overrides.
func (s *statementImpl) effectiveQueryTags() map[string]string {
	var tags map[string]string
	if s.conn != nil {
		tags = maps.Clone(s.conn.queryTags)
	}
	if len(s.queryTags) > 0 && tags == nil {
		tags = make(map[string]string, len(s.queryTags))
	}
	maps.Copy(tags, s.queryTags)
	if len(tags) == 0 {
		return nil
	}
	return tags
}

func withQueryTags(ctx context.Context, tags map[string]string) context.Context {
	if len(tags) == 0 {
		return ctx
	}
	return dbsqlctx.NewContextWithQueryTags(ctx, tags)
}

func (s *statementImpl) SetSqlQuery(query string) error {
	s.query = query
	// Reset prepared statement if query changes
	if s.prepared != nil {
		if err := s.prepared.Close(); err != nil {
			return adbc.Error{
				Code: adbc.StatusInvalidState,
				Msg:  fmt.Sprintf("failed to close previous prepared statement: %v", err),
			}
		}
		s.prepared = nil
	}
	return nil
}

func (s *statementImpl) Prepare(ctx context.Context) error {
	if s.query == "" {
		return adbc.Error{
			Code: adbc.StatusInvalidState,
			Msg:  "no query set",
		}
	}

	stmt, err := s.conn.conn.PrepareContext(ctx, s.query)
	if err != nil {
		return adbc.Error{
			Code: adbc.StatusInvalidState,
			Msg:  fmt.Sprintf("failed to prepare statement: %v", err),
		}
	}

	s.prepared = stmt
	return nil
}

func (s *statementImpl) ExecuteQuery(ctx context.Context) (array.RecordReader, int64, error) {
	// TODO: Prepared statement support with raw connections
	if s.prepared != nil {
		return nil, -1, adbc.Error{
			Code: adbc.StatusNotImplemented,
			Msg:  "Prepared statements are not yet supported via `execute query`",
		}
	}

	if s.query == "" {
		return nil, -1, adbc.Error{
			Code: adbc.StatusInvalidState,
			Msg:  "no query set",
		}
	}

	ctxWithQid := s.withQueryIDCapture(withQueryTags(ctx, s.effectiveQueryTags()))

	// Execute query using raw driver interface to get Arrow batches
	var driverRows driver.Rows
	var err error
	err = s.conn.conn.Raw(func(driverConn interface{}) error {
		// Use raw driver interface for direct Arrow access
		// Convert parameters to driver.NamedValue slice
		queryerCtx := driverConn.(driver.QueryerContext)
		var driverArgs []driver.NamedValue
		driverRows, err = queryerCtx.QueryContext(ctxWithQid, s.query, driverArgs)
		return err
	})

	if err != nil {
		return nil, -1, classifyError("failed to execute query", err)
	}

	// Convert to databricks rows interface to get Arrow batches
	databricksRows, ok := driverRows.(dbsqlrows.Rows)
	if !ok {
		return nil, -1, adbc.Error{
			Code: adbc.StatusInternal,
			Msg:  "driver rows do not support Arrow batches",
		}
	}

	qid, _ := s.lastQueryID.Load().(string)

	// Use the IPC stream interface (zero-copy)
	reader, err := newIPCReaderAdapter(ctx, databricksRows, qid)
	if err != nil {
		return nil, -1, adbc.Error{
			Code: adbc.StatusInternal,
			Msg:  fmt.Sprintf("failed to create IPC reader adapter: %v", err),
		}
	}

	// Return -1 for rowsAffected (unknown) since we can't count without consuming
	// The ADBC spec allows -1 to indicate "unknown number of rows affected"
	return reader, -1, nil
}

func (s *statementImpl) ExecuteUpdate(ctx context.Context) (int64, error) {
	var result sql.Result
	var err error

	ctx = s.withQueryIDCapture(withQueryTags(ctx, s.effectiveQueryTags()))

	if s.prepared != nil {
		result, err = s.prepared.ExecContext(ctx)
	} else if s.query != "" {
		result, err = s.conn.conn.ExecContext(ctx, s.query)
	} else {
		return -1, adbc.Error{
			Code: adbc.StatusInvalidState,
			Msg:  "no query set",
		}
	}

	if err != nil {
		return -1, classifyError("failed to execute update", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return -1, adbc.Error{
			Code: adbc.StatusInternal,
			Msg:  fmt.Sprintf("failed to get rows affected: %v", err),
		}
	}

	return rowsAffected, nil
}

func (s *statementImpl) Bind(ctx context.Context, values arrow.RecordBatch) error {
	return adbc.Error{
		Msg:  "Bind not yet implemented for Databricks driver",
		Code: adbc.StatusNotImplemented,
	}
}

func (s *statementImpl) BindStream(ctx context.Context, stream array.RecordReader) error {
	return adbc.Error{
		Msg:  "Bind not yet implemented for Databricks driver",
		Code: adbc.StatusNotImplemented,
	}
}

func (s *statementImpl) GetParameterSchema() (*arrow.Schema, error) {
	// This would require parsing the SQL query to determine parameter types
	// For now, return nil to indicate unknown schema
	return nil, adbc.Error{
		Code: adbc.StatusNotImplemented,
		Msg:  "parameter schema detection not implemented",
	}
}

func (s *statementImpl) SetSubstraitPlan(plan []byte) error {
	// Databricks SQL doesn't support Substrait plans
	return adbc.Error{
		Code: adbc.StatusNotImplemented,
		Msg:  "Substrait plans not supported",
	}
}

func (s *statementImpl) ExecutePartitions(ctx context.Context) (*arrow.Schema, adbc.Partitions, int64, error) {
	// Databricks SQL doesn't support partitioned result sets
	return nil, adbc.Partitions{}, -1, adbc.Error{
		Code: adbc.StatusNotImplemented,
		Msg:  "partitioned result sets not supported",
	}
}
