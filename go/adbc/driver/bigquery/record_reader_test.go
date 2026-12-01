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
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/bigquery"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	bqapi "google.golang.org/api/bigquery/v2"
	"google.golang.org/api/option"
)

func TestRunQueryRecoversExistingJobAfterDuplicateInsert(t *testing.T) {
	const (
		projectID = "test-project"
		location  = "us-west1"
	)

	submittedJobIDs := make(map[string]struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")

		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/bigquery/v2/projects/test-project/jobs":
			var submitted struct {
				JobReference struct {
					JobID string `json:"jobId"`
				} `json:"jobReference"`
			}
			if err := json.NewDecoder(r.Body).Decode(&submitted); err != nil {
				t.Fatalf("decode submitted job: %v", err)
			}
			submittedJobID := submitted.JobReference.JobID
			if submittedJobID == "" {
				t.Fatal("expected the driver to submit a job ID")
			}
			if _, exists := submittedJobIDs[submittedJobID]; exists {
				t.Errorf("expected a distinct job ID for each execution, got %q twice", submittedJobID)
			}
			submittedJobIDs[submittedJobID] = struct{}{}

			w.WriteHeader(http.StatusConflict)
			_, _ = fmt.Fprint(w, `{"error":{"code":409,"message":"Already Exists: Job duplicate"}}`)

		case r.Method == http.MethodGet && r.URL.Path[:len("/bigquery/v2/projects/test-project/jobs/")] == "/bigquery/v2/projects/test-project/jobs/":
			submittedJobID := r.URL.Path[len("/bigquery/v2/projects/test-project/jobs/"):]
			_, _ = fmt.Fprintf(w, `{"configuration":{"query":{"query":"SELECT 1","useLegacySql":false}},"jobReference":{"projectId":%q,"location":%q,"jobId":%q},"status":{"state":"DONE"}}`, projectID, location, submittedJobID)

		case r.Method == http.MethodGet && r.URL.Path[:len("/bigquery/v2/projects/test-project/queries/")] == "/bigquery/v2/projects/test-project/queries/":
			submittedJobID := r.URL.Path[len("/bigquery/v2/projects/test-project/queries/"):]
			_, _ = fmt.Fprintf(w, `{"jobComplete":true,"jobReference":{"projectId":%q,"location":%q,"jobId":%q},"schema":{"fields":[]},"totalRows":"0"}`, projectID, location, submittedJobID)

		default:
			t.Fatalf("unexpected BigQuery request: %s %s", r.Method, r.URL.Path)
		}
	}))
	defer srv.Close()

	client, err := bigquery.NewClient(
		context.Background(),
		projectID,
		option.WithEndpoint(srv.URL+"/bigquery/v2/"),
		option.WithHTTPClient(srv.Client()),
		option.WithoutAuthentication(),
	)
	if err != nil {
		t.Fatalf("create BigQuery client: %v", err)
	}
	defer client.Close()

	query := client.Query("SELECT 1")
	query.Location = location

	ctx := context.WithValue(context.Background(), ContextKeyUseStorageApiDisabledClient, false)
	for range 2 {
		iterator, rows, err := runQuery(ctx, client, query, false, false, memory.DefaultAllocator)
		if err != nil {
			t.Fatalf("run query after duplicate insert: %v", err)
		}
		if iterator == nil {
			t.Fatal("expected an iterator for the recovered job")
		}
		if rows != 0 {
			t.Fatalf("expected zero rows, got %d", rows)
		}
	}
	if len(submittedJobIDs) != 2 {
		t.Fatalf("expected two distinct submitted job IDs, got %d", len(submittedJobIDs))
	}
}

// A job that failed with one of jobRetryReasons comes back tagged, without
// being polled forever (dbt-labs/dbt#16731); other failures keep the Job.Read error.
func TestRunQueryFailedJob(t *testing.T) {
	for _, reason := range append([]string{"invalidQuery"}, jobRetryReasons...) {
		t.Run(reason, func(t *testing.T) {
			var job map[string]any
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				switch {
				case r.Method == http.MethodPost:
					_ = json.NewDecoder(r.Body).Decode(&job)
					job["status"] = map[string]string{"state": "RUNNING"}
				case strings.Contains(r.URL.Path, "/jobs/"):
					job["status"] = map[string]any{"state": "DONE", "errorResult": map[string]string{"reason": reason, "message": "injected"}}
				default:
					w.WriteHeader(http.StatusBadRequest)
					fmt.Fprintf(w, `{"error":{"code":400,"message":"injected","errors":[{"reason":%q}]}}`, reason)
					return
				}
				_ = json.NewEncoder(w).Encode(job)
			}))
			defer srv.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			client, err := bigquery.NewClient(ctx, "p", option.WithEndpoint(srv.URL+"/bigquery/v2/"), option.WithHTTPClient(srv.Client()), option.WithoutAuthentication())
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()

			_, _, err = runQuery(ctx, client, client.Query("SELECT 1"), false, false, memory.DefaultAllocator)

			var ae adbc.Error
			tag := ""
			if errors.As(err, &ae) && len(ae.Details) == 1 && ae.Details[0].Key() == ErrorDetailJobErrorReason {
				v, _ := ae.Details[0].Serialize()
				tag = string(v)
			}
			if reason == "invalidQuery" {
				if tag != "" || !strings.Contains(err.Error(), "googleapi: Error 400") {
					t.Fatalf("want the untagged Job.Read error, got tag=%q: %v", tag, err)
				}
			} else if tag != reason {
				t.Fatalf("want tag %q, got %q: %v", reason, tag, err)
			}
		})
	}
}

func TestEmptyArrowIteratorNext(t *testing.T) {
	iter := emptyArrowIterator{}
	res, err := iter.Next()

	if res != nil {
		t.Errorf("Expected the result from Next to be nil, but got %v", res)
	}
	if err == nil {
		t.Errorf("Expected an error from Next, but got nil")
	}
}

func TestEmptyArrowIteratorSchema(t *testing.T) {
	iter := emptyArrowIterator{}
	schema := iter.Schema()

	if len(schema) > 0 {
		t.Errorf("Expected an empty schema, but got %d", len(schema))
	}
}

func TestEmptyArrowIteratorSerializedArrowSchema(t *testing.T) {
	iter := emptyArrowIterator{}
	bytes := iter.SerializedArrowSchema()

	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	rdr, _ := ipcReaderFromArrowIterator(iter, alloc)
	if len(rdr.Schema().Fields()) > 0 {
		t.Errorf("Expected an empty schema, but got %d bytes", len(bytes))
	}
}

func TestNonEmptySchemaSerializes(t *testing.T) {
	schema := bigquery.Schema{
		&bigquery.FieldSchema{
			Name: "foo",
			Type: bigquery.BooleanFieldType,
		},
		&bigquery.FieldSchema{
			Name: "bar",
			Type: bigquery.IntegerFieldType,
		},
		&bigquery.FieldSchema{
			Name: "baz",
			Type: bigquery.RecordFieldType,
			Schema: bigquery.Schema{
				&bigquery.FieldSchema{
					Name: "a",
					Type: bigquery.StringFieldType,
				},
			},
		},
	}
	empty := emptyArrowIterator{}
	nonEmpty := emptyArrowIterator{schema}

	if bytes.Equal(empty.SerializedArrowSchema(), nonEmpty.SerializedArrowSchema()) {
		t.Errorf("Expected non-empty schema to serialize differently than empty schema")
	}

}

// A zero-row result with a RANGE column used to exit the process from
// SerializedArrowSchema.
func TestEmptyArrowIteratorRangeColumn(t *testing.T) {
	schema := bigquery.Schema{
		&bigquery.FieldSchema{
			Name:             "range_date_column",
			Type:             bigquery.RangeFieldType,
			RangeElementType: &bigquery.RangeElementType{Type: bigquery.DateFieldType},
		},
	}
	iter := emptyArrowIterator{schema}

	alloc := memory.NewCheckedAllocator(memory.DefaultAllocator)
	rdr, err := ipcReaderFromArrowIterator(iter, alloc)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	defer rdr.Release()

	fields := rdr.Schema().Fields()
	if len(fields) != 1 {
		t.Fatalf("expected 1 field, got %d", len(fields))
	}
	if got, want := fields[0].Type.String(), "struct<start: date32 nullable, end: date32 nullable>"; got != want {
		t.Errorf("expected type %q, got %q", want, got)
	}
	if rdr.Next() {
		t.Errorf("expected no records")
	}
}

func TestExecuteUpdateWaitsWithoutReadingResults(t *testing.T) {
	for _, tc := range []struct {
		name       string
		reason     string
		affected   int64
		dmlStats   bool
		zeroDML    bool
		complete   bool
		dryRun     bool
		timeout    bool
		boundRows  int32
		failAt     int32
		unknownAt  int32
		wantRows   int64
		wantStatus adbc.Status
	}{
		{name: "completed on insert", complete: true, dmlStats: true, wantRows: 6},
		{name: "running on insert", dmlStats: true, wantRows: 6},
		{name: "unknown row count", complete: true, wantRows: -1},
		{name: "dry run has no completed job ID", complete: true, dryRun: true, wantRows: -1},
		{name: "affected row count", complete: true, affected: 4, wantRows: 4},
		{name: "known zero", complete: true, zeroDML: true, wantRows: 0},
		{name: "retryable job failure", reason: "rateLimitExceeded", wantRows: -1, wantStatus: adbc.StatusInternal},
		{name: "terminal job failure", reason: "invalidQuery", wantRows: -1},
		{name: "deadline while running", timeout: true, wantRows: -1, wantStatus: adbc.StatusTimeout},
		{name: "bound rows", complete: true, dmlStats: true, boundRows: 2, wantRows: 12},
		{name: "bound rows with unknown count", complete: true, dmlStats: true, boundRows: 2, unknownAt: 2, wantRows: -1},
		{name: "bound rows with partial failure", complete: true, dmlStats: true, boundRows: 3, failAt: 2, reason: "invalidQuery", wantRows: -1},
		{name: "bound rows with partial retryable failure", complete: true, dmlStats: true, boundRows: 3, failAt: 2, reason: "rateLimitExceeded", wantRows: -1, wantStatus: adbc.StatusInternal},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var inserts, polls atomic.Int32
			var submittedID atomic.Value
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				const jobsPath = "/bigquery/v2/projects/test-project/jobs"
				job := bqapi.Job{Status: &bqapi.JobStatus{State: "DONE"}}
				switch {
				case r.Method == http.MethodPost && r.URL.Path == jobsPath:
					if err := json.NewDecoder(r.Body).Decode(&job); err != nil {
						t.Error(err)
						w.WriteHeader(http.StatusBadRequest)
						return
					}
					job.JobReference.Location = "US"
					inserts.Add(1)
					if submittedID.Swap(job.JobReference.JobId) == job.JobReference.JobId {
						t.Error("reused the preceding job ID for a bound parameter")
					}
					if !tc.complete {
						job.Status.State = "RUNNING"
					}
				case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, jobsPath+"/"):
					polls.Add(1)
					job.JobReference = &bqapi.JobReference{
						ProjectId: "test-project", Location: "US", JobId: strings.TrimPrefix(r.URL.Path, jobsPath+"/"),
					}
					if tc.timeout {
						job.Status.State = "RUNNING"
					}
				default:
					t.Errorf("unexpected request: %s %s", r.Method, r.URL.Path)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if job.Status.State == "DONE" {
					if tc.reason != "" && (tc.failAt == 0 || tc.failAt == inserts.Load()) {
						job.Status.ErrorResult = &bqapi.ErrorProto{Reason: tc.reason, Message: "injected"}
					}
					stats := &bqapi.JobStatistics2{NumDmlAffectedRows: tc.affected}
					if tc.zeroDML {
						stats.DmlStats = &bqapi.DmlStatistics{}
					} else if tc.dmlStats && tc.unknownAt != inserts.Load() {
						stats.DmlStats = &bqapi.DmlStatistics{InsertedRowCount: 1, UpdatedRowCount: 2, DeletedRowCount: 3}
					}
					job.Statistics = &bqapi.JobStatistics{Query: stats}
				}
				w.Header().Set("Content-Type", "application/json")
				if err := json.NewEncoder(w).Encode(job); err != nil {
					t.Error(err)
				}
			}))
			defer server.Close()

			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			client, err := bigquery.NewClient(ctx, "test-project", option.WithEndpoint(server.URL+"/bigquery/v2/"),
				option.WithHTTPClient(server.Client()), option.WithoutAuthentication())
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()

			stmt := &statement{
				cnxn:          &connectionImpl{client: client},
				queryConfig:   bigquery.QueryConfig{Q: "MERGE", JobTimeout: time.Second, DryRun: tc.dryRun},
				alloc:         memory.DefaultAllocator,
				linkFailedJob: true,
			}
			stmt.lastUpdateJobID.Store("previous-job")
			defer stmt.Close()
			if tc.boundRows > 0 {
				stmt.queryConfig.Q = "UPDATE t SET value = ?"
				schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int64}}, nil)
				builder := array.NewRecordBuilder(memory.DefaultAllocator, schema)
				defer builder.Release()
				builder.Field(0).(*array.Int64Builder).AppendValues([]int64{1, 2, 3}[:tc.boundRows], nil)
				batch := builder.NewRecordBatch()
				defer batch.Release()
				if err := stmt.Bind(ctx, batch); err != nil {
					t.Fatal(err)
				}
			}
			if tc.timeout {
				updateCtx, cancelUpdate := context.WithTimeout(ctx, 500*time.Millisecond)
				defer cancelUpdate()
				ctx = updateCtx
			}
			rows, err := stmt.ExecuteUpdate(ctx)
			if rows != tc.wantRows || (err != nil) != (tc.reason != "" || tc.timeout) {
				t.Fatalf("ExecuteUpdate() = (%d, %v), want %d rows and error reason %q", rows, err, tc.wantRows, tc.reason)
			}
			jobID, optionErr := stmt.GetOption(OptionStringLastUpdateJobID)
			wantJobID := ""
			if err == nil && !tc.dryRun {
				wantJobID = submittedID.Load().(string)
			}
			if optionErr != nil || jobID != wantJobID {
				t.Fatalf("last update job ID = (%q, %v) after execution error %v", jobID, optionErr, err)
			}
			if tc.reason != "" && (!strings.Contains(err.Error(), "injected") ||
				!strings.Contains(err.Error(), "j=bq:US:"+submittedID.Load().(string))) {
				t.Fatalf("expected the job error and link, got %v", err)
			}
			if tc.wantStatus != 0 {
				var adbcErr adbc.Error
				if !errors.As(err, &adbcErr) || adbcErr.Code != tc.wantStatus {
					t.Fatalf("expected ADBC status %v, got %v", tc.wantStatus, err)
				}
				hasRetryTag := slices.ContainsFunc(adbcErr.Details, func(detail adbc.ErrorDetail) bool {
					return detail.Key() == ErrorDetailJobErrorReason
				})
				if hasRetryTag != (tc.reason == "rateLimitExceeded" && tc.failAt == 0) {
					t.Fatalf("unexpected retry tag on failed job: %v", adbcErr.Details)
				}
			}
			wantInserts := max(1, tc.boundRows)
			if tc.failAt != 0 {
				wantInserts = tc.failAt
			}
			if inserts.Load() != wantInserts || (polls.Load() != 0) == tc.complete {
				t.Fatalf("sent %d inserts and %d polls, want %d inserts with complete=%v",
					inserts.Load(), polls.Load(), wantInserts, tc.complete)
			}
		})
	}
}
