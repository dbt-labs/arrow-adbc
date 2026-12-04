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

package bigquery

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sync/atomic"
	"time"

	"cloud.google.com/go/bigquery"

	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/google/uuid"
	"golang.org/x/sync/errgroup"
	"google.golang.org/api/googleapi"
	"google.golang.org/api/iterator"
)

const (
	MetadataKeyBigqueryQueryID = "BIGQUERY:query_id"
)

type reader struct {
	refCount   int64
	schema     *arrow.Schema
	chs        []chan arrow.RecordBatch
	curChIndex int
	rec        arrow.RecordBatch
	err        error

	cancelFn context.CancelFunc
}

func checkContext(ctx context.Context, maybeErr error) error {
	if maybeErr != nil {
		return maybeErr
	} else if errors.Is(ctx.Err(), context.Canceled) {
		return adbc.Error{Msg: ctx.Err().Error(), Code: adbc.StatusCancelled}
	} else if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		return adbc.Error{Msg: ctx.Err().Error(), Code: adbc.StatusTimeout}
	}
	return ctx.Err()
}

// queryOptions controls how runQuery starts a query and reads its results.
type queryOptions struct {
	jobCreationMode string
	linkFailedJob   bool
	// storage reads results larger than inlineRowLimit. Nil reads every page
	// inline.
	storage *storageReader
}

func runQuery(ctx context.Context, client *bigquery.Client, query *bigquery.Query, executeUpdate bool, opts queryOptions, alloc memory.Allocator) (bigquery.ArrowIterator, int64, error) {
	if !executeUpdate && usesJobsQuery(opts.jobCreationMode) && canUseJobsQuery(&query.QueryConfig) {
		return runJobsQuery(ctx, client, query, opts, alloc)
	}

	// A Query can be reused for bound parameter rows. Give every execution its
	// own ID, then reuse that ID only to recover a duplicate insert response.
	query.JobID = "adbc-" + uuid.NewString()

	job, err := query.Run(ctx)
	var apiErr *googleapi.Error
	if errors.As(err, &apiErr) && apiErr.Code == http.StatusConflict {
		job, err = client.JobFromIDLocation(ctx, query.JobID, query.Location)
	}
	if err != nil {
		if ctx.Err() != nil {
			// The insert may have created the job before the context ended.
			jobID, location := query.JobID, query.Location
			cancelInBackground(ctx, func(ctx context.Context) error {
				job, err := client.JobFromIDLocation(ctx, jobID, location)
				if err != nil {
					return err
				}
				return job.Cancel(ctx)
			})
		}
		return nil, -1, err
	}
	if executeUpdate {
		return nil, 0, nil
	}

	link := jobLink(job)
	// Return terminal failures before Job.Read gets stuck polling them.
	// The client decides whether to retry
	status, err := waitForQueryJob(ctx, job)
	if err != nil {
		if ctx.Err() != nil {
			cancelInBackground(ctx, job.Cancel)
		}
		return nil, -1, err
	}
	var jobErr *bigquery.Error
	if errors.As(status.Err(), &jobErr) && slices.Contains(jobRetryReasons, jobErr.Reason) {
		err := jobErrorWithReason(jobErr.Reason, jobErr.Message)
		if opts.linkFailedJob {
			err.Msg += fmt.Sprintf(" (Query: %s)", link)
		}
		return nil, -1, err
	}
	iter, err := job.Read(ctx)
	if err != nil {
		if opts.linkFailedJob {
			return nil, -1, fmt.Errorf("%w (Query: %s)", err, link)
		}
		return nil, -1, err
	}

	// jobs.query results come with a cached first page, which a page size
	// would discard. These don't.
	iter.PageInfo().MaxSize = inlineRowLimit
	arrowIterator, err := readQueryResults(ctx, job, iter, opts.storage, query.Q, alloc)
	if err != nil {
		if opts.linkFailedJob {
			return nil, -1, fmt.Errorf("%w (Query: %s)", err, link)
		}
		return nil, -1, err
	}
	totalRows := int64(iter.TotalRows)

	// Store job ID in query for adding to metadata
	query.JobID = job.ID()
	return arrowIterator, totalRows, nil
}

// runJobsQuery runs query with jobs.query, which creates the job, waits for
// it and returns the first results page in one call.
func runJobsQuery(ctx context.Context, client *bigquery.Client, query *bigquery.Query, opts queryOptions, alloc memory.Allocator) (bigquery.ArrowIterator, int64, error) {
	// The library only uses jobs.query when it may pick the job ID.
	query.JobID = ""
	// jobs.query doesn't fall back to the client location like jobs.insert.
	if query.Location == "" {
		query.Location = client.Location
	}
	iter, err := query.Read(ctx)
	if err != nil {
		var apiErr *googleapi.Error
		if errors.As(err, &apiErr) && len(apiErr.Errors) > 0 && slices.Contains(jobRetryReasons, apiErr.Errors[0].Reason) {
			return nil, -1, jobErrorWithReason(apiErr.Errors[0].Reason, apiErr.Errors[0].Message)
		}
		return nil, -1, err
	}

	// job is nil when BigQuery ran the query without one.
	job := iter.SourceJob()
	arrowIterator, err := readQueryResults(ctx, job, iter, opts.storage, query.Q, alloc)
	if err != nil {
		if job != nil && opts.linkFailedJob {
			return nil, -1, fmt.Errorf("%w (Query: %s)", err, jobLink(job))
		}
		return nil, -1, err
	}
	if job != nil {
		query.JobID = job.ID()
	} else {
		query.JobID = iter.QueryID()
	}
	return arrowIterator, int64(iter.TotalRows), nil
}

func validateJobCreationMode(mode string) error {
	switch mode {
	case OptionValueJobCreationModeRequired, OptionValueJobCreationModeQuery, OptionValueJobCreationModeOptional:
		return nil
	}
	return adbc.Error{
		Code: adbc.StatusInvalidArgument,
		Msg: fmt.Sprintf("invalid value for %s: %q, expected %q, %q or %q", OptionStringQueryJobCreationMode, mode,
			OptionValueJobCreationModeRequired, OptionValueJobCreationModeQuery, OptionValueJobCreationModeOptional),
	}
}

func jobCreationModeOrDefault(mode string) string {
	if mode == "" {
		return OptionValueJobCreationModeRequired
	}
	return mode
}

func usesJobsQuery(mode string) bool {
	return mode == OptionValueJobCreationModeQuery || mode == OptionValueJobCreationModeOptional
}

// canUseJobsQuery mirrors the configs Query.Read sends with jobs.insert
// instead of jobs.query. Query.Read also rejects dry runs.
func canUseJobsQuery(cfg *bigquery.QueryConfig) bool {
	return !cfg.DryRun &&
		cfg.Dst == nil &&
		cfg.TableDefinitions == nil &&
		cfg.CreateDisposition == "" &&
		cfg.WriteDisposition == "" &&
		(cfg.Priority == "" || cfg.Priority == bigquery.InteractivePriority) &&
		!cfg.UseLegacySQL &&
		cfg.MaxBillingTier == 0 &&
		cfg.TimePartitioning == nil &&
		cfg.RangePartitioning == nil &&
		cfg.Clustering == nil &&
		cfg.DestinationEncryptionConfig == nil &&
		cfg.SchemaUpdateOptions == nil &&
		cfg.JobTimeout == 0 &&
		!cfg.Continuous
}

func jobErrorWithReason(reason, message string) adbc.Error {
	return adbc.Error{
		Code:    adbc.StatusInternal,
		Msg:     fmt.Sprintf("%s: %s", reason, message),
		Details: []adbc.ErrorDetail{&adbc.TextErrorDetail{Name: ErrorDetailJobErrorReason, Detail: reason}},
	}
}

// jobLink builds a console link to job.
// The project id, location, and job id are all URL-safe:
// Project id and job id can only contain URL safe characters: https://cloud.google.com/bigquery/docs/reference/rest/v2/JobReference
// Locations are also URL-safe, listed here: https://cloud.google.com/bigquery/docs/locations
func jobLink(job *bigquery.Job) string {
	return fmt.Sprintf("https://console.cloud.google.com/bigquery?project=%s&j=bq:%s:%s&page=queryresults", job.ProjectID(), job.Location(), job.ID())
}

// cancelInBackground cancels a job the caller stopped waiting for, so it
// doesn't keep running and billing. It is best effort.
func cancelInBackground(ctx context.Context, cancel func(context.Context) error) {
	go func() {
		ctx, done := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer done()
		_ = cancel(ctx)
	}()
}

// inlineRowLimit is the largest result read inline. Smaller results skip the
// Storage Read API, whose session setup costs more than reading them.
const inlineRowLimit = 10000

// readQueryResults reads results inline from iter, which must not use the
// Storage Read API. Larger results go to storage. job is nil when the query
// ran without one.
func readQueryResults(ctx context.Context, job *bigquery.Job, iter *bigquery.RowIterator, storage *storageReader, sql string, alloc memory.Allocator) (bigquery.ArrowIterator, error) {
	large := func() bool { return storage != nil && job != nil && iter.TotalRows > inlineRowLimit }
	// Jobs we waited for already know their row count.
	if large() {
		return storage.read(ctx, job, sql, iter.Schema)
	}

	rows, err := newRowArrowIterator(iter, alloc)
	if err != nil {
		return nil, err
	}
	iter.PageInfo().MaxSize = inlineRowLimit
	// jobs.query reports the row count with its first page. Keep results
	// that fit on that page.
	if large() && iter.PageInfo().Token != "" {
		return storage.read(ctx, job, sql, iter.Schema)
	}
	if rows.empty() {
		// Keep the schema zero-row results have always had.
		return newEmptyArrowIterator(iter.Schema)
	}
	return rows, nil
}

func ipcReaderFromArrowIterator(arrowIterator bigquery.ArrowIterator, alloc memory.Allocator) (*ipc.Reader, error) {
	return ipc.NewReader(&arrowIteratorReader{it: arrowIterator}, ipc.WithAllocator(alloc))
}

// arrowIteratorReader matches bigquery.NewArrowIteratorReader, which panics
// when the iterator returns an error.
type arrowIteratorReader struct {
	it  bigquery.ArrowIterator
	buf *bytes.Buffer
}

func (r *arrowIteratorReader) Read(p []byte) (int, error) {
	if r.buf == nil {
		r.buf = bytes.NewBuffer(r.it.SerializedArrowSchema())
	}
	for r.buf.Len() == 0 {
		batch, err := r.it.Next()
		if errors.Is(err, iterator.Done) {
			return 0, io.EOF
		}
		if err != nil {
			return 0, err
		}
		r.buf.Write(batch.Data)
	}
	return r.buf.Read(p)
}

func getQueryParameter(values arrow.RecordBatch, row int, parameterMode string) ([]bigquery.QueryParameter, error) {
	parameters := make([]bigquery.QueryParameter, values.NumCols())
	includeName := parameterMode == OptionValueQueryParameterModeNamed
	schema := values.Schema()
	for i, v := range values.Columns() {
		pi, err := arrowValueToQueryParameterValue(schema.Field(i), v, row)
		if err != nil {
			return nil, err
		}
		parameters[i] = pi
		if includeName {
			parameters[i].Name = values.ColumnName(i)
		}
	}
	return parameters, nil
}

func runPlainQuery(ctx context.Context, client *bigquery.Client, query *bigquery.Query, alloc memory.Allocator, resultRecordBufferSize int, opts queryOptions) (bigqueryRdr *reader, totalRows int64, err error) {
	// Release cancels ctx, which also stops Storage Read streams.
	ctx, cancelFn := context.WithCancel(ctx)
	chs := make([]chan arrow.RecordBatch, 1)
	ch := make(chan arrow.RecordBatch, resultRecordBufferSize)
	chs[0] = ch

	defer func() {
		if err != nil {
			close(ch)
			cancelFn()
		}
	}()

	arrowIterator, totalRows, err := runQuery(ctx, client, query, false, opts, alloc)
	if err != nil {
		return nil, -1, err
	}
	rdr, err := ipcReaderFromArrowIterator(arrowIterator, alloc)
	if err != nil {
		return nil, -1, err
	}

	schema := schemaWithQueryId(rdr.Schema(), query)

	bigqueryRdr = &reader{
		refCount:   1,
		chs:        chs,
		curChIndex: 0,
		err:        nil,
		cancelFn:   cancelFn,
		schema:     schema,
	}

	go func() {
		defer rdr.Release()
		for rdr.Next() && ctx.Err() == nil {
			rec := rdr.RecordBatch()
			rec.Retain()
			ch <- rec
		}

		err = checkContext(ctx, rdr.Err())
		defer close(ch)
	}()
	return bigqueryRdr, totalRows, nil
}

func queryRecordWithSchemaCallback(ctx context.Context, group *errgroup.Group, client *bigquery.Client, query *bigquery.Query, rec arrow.RecordBatch, ch chan arrow.RecordBatch, parameterMode string, alloc memory.Allocator, rdrSchema func(schema *arrow.Schema), opts queryOptions) (int64, error) {
	totalRows := int64(-1)
	for i := 0; i < int(rec.NumRows()); i++ {
		parameters, err := getQueryParameter(rec, i, parameterMode)
		if err != nil {
			return -1, err
		}
		if parameters != nil {
			query.Parameters = parameters
		}

		arrowIterator, rows, err := runQuery(ctx, client, query, false, opts, alloc)
		if err != nil {
			return -1, err
		}
		totalRows = rows
		rdr, err := ipcReaderFromArrowIterator(arrowIterator, alloc)
		if err != nil {
			return -1, err
		}
		schema := schemaWithQueryId(rdr.Schema(), query)
		rdrSchema(schema)
		group.Go(func() error {
			defer rdr.Release()
			for rdr.Next() && ctx.Err() == nil {
				rec := rdr.RecordBatch()
				rec.Retain()
				ch <- rec
			}
			return checkContext(ctx, rdr.Err())
		})
	}
	return totalRows, nil
}

// kicks off a goroutine for each endpoint and returns a reader which
// gathers all of the records as they come in.
func newRecordReader(ctx context.Context, client *bigquery.Client, query *bigquery.Query, boundParameters array.RecordReader, parameterMode string, alloc memory.Allocator, resultRecordBufferSize, prefetchConcurrency int, opts queryOptions) (bigqueryRdr *reader, totalRows int64, err error) {
	if boundParameters == nil {
		return runPlainQuery(ctx, client, query, alloc, resultRecordBufferSize, opts)
	}
	defer boundParameters.Release()

	totalRows = 0
	// BigQuery can expose result sets as multiple streams when using certain APIs
	// for now lets keep this and set the number of channels to 1
	// when we need to adapt to multiple streams we can change the value here
	chs := make([]chan arrow.RecordBatch, 1)

	ch := make(chan arrow.RecordBatch, resultRecordBufferSize)
	group, ctx := errgroup.WithContext(ctx)
	group.SetLimit(prefetchConcurrency)
	ctx, cancelFn := context.WithCancel(ctx)
	chs[0] = ch

	defer func() {
		if err != nil {
			close(ch)
			cancelFn()
		}
	}()

	bigqueryRdr = &reader{
		refCount: 1,
		chs:      chs,
		err:      nil,
		cancelFn: cancelFn,
		schema:   nil,
	}

	for boundParameters.Next() {
		rec := boundParameters.RecordBatch()
		// Each call to Record() on the record reader is allowed to release the previous record
		// and since we're doing this sequentially
		// we don't need to call rec.Retain() here and call call rec.Release() in queryRecordWithSchemaCallback
		batchRows, err := queryRecordWithSchemaCallback(ctx, group, client, query, rec, ch, parameterMode, alloc, func(schema *arrow.Schema) {
			bigqueryRdr.schema = schema
		}, opts)
		if err != nil {
			return nil, -1, err
		}
		totalRows += batchRows
	}
	bigqueryRdr.err = group.Wait()
	defer close(ch)
	return bigqueryRdr, totalRows, nil
}

func schemaWithQueryId(schema *arrow.Schema, query *bigquery.Query) *arrow.Schema {
	meta := schema.Metadata().ToMap()
	meta[MetadataKeyBigqueryQueryID] = query.JobID
	finalMeta := arrow.MetadataFrom(meta)

	return arrow.NewSchema(schema.Fields(), &finalMeta)
}

func (r *reader) Retain() {
	atomic.AddInt64(&r.refCount, 1)
}

func (r *reader) Release() {
	if atomic.AddInt64(&r.refCount, -1) == 0 {
		if r.rec != nil {
			r.rec.Release()
		}
		r.cancelFn()
		for _, ch := range r.chs {
			for rec := range ch {
				rec.Release()
			}
		}
	}
}

func (r *reader) Err() error {
	return r.err
}

func (r *reader) Next() bool {
	if r.rec != nil {
		r.rec.Release()
		r.rec = nil
	}

	if r.curChIndex >= len(r.chs) {
		return false
	}
	var ok bool
	for r.curChIndex < len(r.chs) {
		if r.rec, ok = <-r.chs[r.curChIndex]; ok {
			break
		}
		r.curChIndex++
	}
	return r.rec != nil
}

func (r *reader) Schema() *arrow.Schema {
	return r.schema
}

func (r *reader) Record() arrow.RecordBatch {
	return r.rec
}

func (r *reader) RecordBatch() arrow.RecordBatch {
	return r.rec
}

type emptyArrowIterator struct {
	schema bigquery.Schema
}

func newEmptyArrowIterator(schema bigquery.Schema) (emptyArrowIterator, error) {
	if _, err := buildArrowSchema(schema); err != nil {
		return emptyArrowIterator{}, err
	}
	return emptyArrowIterator{schema}, nil
}

func buildArrowSchema(schema bigquery.Schema) (*arrow.Schema, error) {
	fields := make([]arrow.Field, len(schema))
	for i, field := range schema {
		f, err := buildField(field, 0)
		if err != nil {
			return nil, fmt.Errorf("error building field %s: %w", field.Name, err)
		}
		fields[i] = f
	}
	return arrow.NewSchema(fields, nil), nil
}

func (e emptyArrowIterator) Next() (*bigquery.ArrowRecordBatch, error) {
	return nil, iterator.Done
}

func (e emptyArrowIterator) Schema() bigquery.Schema {
	return e.schema
}

// SerializedArrowSchema returns nil if the schema can't be built. The IPC
// reader then fails with an error. newEmptyArrowIterator reports the cause.
func (e emptyArrowIterator) SerializedArrowSchema() []byte {
	arrowSchema, err := buildArrowSchema(e.schema)
	if err != nil {
		return nil
	}
	var buf bytes.Buffer
	writer := ipc.NewWriter(&buf, ipc.WithSchema(arrowSchema))
	if err := writer.Close(); err != nil {
		return nil
	}
	return buf.Bytes()
}

var _ array.RecordReader = (*reader)(nil)
