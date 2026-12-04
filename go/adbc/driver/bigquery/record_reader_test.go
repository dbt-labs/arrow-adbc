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
	"strings"
	"testing"
	"time"

	"cloud.google.com/go/bigquery"
	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow/memory"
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

	ctx := context.Background()
	for range 2 {
		iterator, rows, err := runQuery(ctx, client, query, false, queryOptions{}, memory.DefaultAllocator)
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

			_, _, err = runQuery(ctx, client, client.Query("SELECT 1"), false, queryOptions{}, memory.DefaultAllocator)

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

// newJobsQueryServer answers jobs.query with resp and fails any other request.
// It records each jobs.query request body.
func newJobsQueryServer(t *testing.T, status int, resp string, opts ...option.ClientOption) (*bigquery.Client, *[]map[string]any) {
	var reqs []map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodPost || !strings.HasSuffix(r.URL.Path, "/queries") {
			t.Errorf("unexpected BigQuery request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		var req map[string]any
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Errorf("decode jobs.query request: %v", err)
		}
		reqs = append(reqs, req)
		w.WriteHeader(status)
		_, _ = w.Write([]byte(resp))
	}))
	t.Cleanup(srv.Close)
	opts = append([]option.ClientOption{option.WithEndpoint(srv.URL + "/bigquery/v2/"), option.WithHTTPClient(srv.Client()), option.WithoutAuthentication()}, opts...)
	client, err := bigquery.NewClient(context.Background(), "p", opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client, &reqs
}

func TestRunQueryWithJobsQuery(t *testing.T) {
	const page = `"jobComplete":true,"totalRows":"2","schema":{"fields":[{"name":"x","type":"INTEGER"}]},"rows":[{"f":[{"v":"1"}]},{"f":[{"v":"2"}]}]`
	cases := []struct {
		name, mode, resp, wantID, wantCreation string
		clientOpts                             []option.ClientOption
	}{
		{
			name:   "job",
			mode:   OptionValueJobCreationModeQuery,
			resp:   `{"jobReference":{"projectId":"p","jobId":"job_1","location":"US"},"queryId":"q_1",` + page + `}`,
			wantID: "job_1",
		},
		{
			name:         "no job",
			mode:         OptionValueJobCreationModeOptional,
			resp:         `{"queryId":"q_1",` + page + `}`,
			wantID:       "q_1",
			wantCreation: "JOB_CREATION_OPTIONAL",
			clientOpts:   []option.ClientOption{bigquery.WithDefaultJobCreationMode(bigquery.JobCreationModeOptional)},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			client, reqs := newJobsQueryServer(t, http.StatusOK, tc.resp, tc.clientOpts...)
			query := client.Query("SELECT x")
			query.Labels = map[string]string{"k": "v"}
			opts := queryOptions{jobCreationMode: tc.mode, storage: &storageReader{client: client}}

			it, n, err := runQuery(context.Background(), client, query, false, opts, memory.DefaultAllocator)
			if err != nil {
				t.Fatal(err)
			}
			if n != 2 || query.JobID != tc.wantID {
				t.Fatalf("got %d rows and ID %q, want 2 and %q", n, query.JobID, tc.wantID)
			}
			rdr, err := ipcReaderFromArrowIterator(it, memory.DefaultAllocator)
			if err != nil {
				t.Fatal(err)
			}
			defer rdr.Release()
			rows := 0
			for rdr.Next() {
				rows += int(rdr.RecordBatch().NumRows())
			}
			if rdr.Err() != nil || rows != 2 {
				t.Fatalf("read %d rows: %v", rows, rdr.Err())
			}

			if len(*reqs) != 1 {
				t.Fatalf("want one jobs.query request, got %d", len(*reqs))
			}
			req := (*reqs)[0]
			if got, _ := req["jobCreationMode"].(string); got != tc.wantCreation {
				t.Errorf("jobCreationMode = %q, want %q", got, tc.wantCreation)
			}
			if labels, _ := req["labels"].(map[string]any); labels["k"] != "v" {
				t.Errorf("labels = %v, want k=v", req["labels"])
			}
		})
	}
}

// jobs.query reports a failed job as an API error. Retryable reasons are
// tagged like failed jobs from jobs.insert.
func TestRunQueryWithJobsQueryFailedJob(t *testing.T) {
	for _, tc := range []struct {
		reason string
		status int
	}{{"backendError", http.StatusInternalServerError}, {"invalidQuery", http.StatusBadRequest}} {
		t.Run(tc.reason, func(t *testing.T) {
			resp := fmt.Sprintf(`{"error":{"code":%d,"message":"injected","errors":[{"reason":%q,"message":"injected"}]}}`, tc.status, tc.reason)
			client, _ := newJobsQueryServer(t, tc.status, resp)
			// The library retries backendError until the context ends.
			ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
			defer cancel()

			opts := queryOptions{jobCreationMode: OptionValueJobCreationModeQuery}
			_, _, err := runQuery(ctx, client, client.Query("SELECT 1"), false, opts, memory.DefaultAllocator)

			var ae adbc.Error
			tag := ""
			if errors.As(err, &ae) && len(ae.Details) == 1 && ae.Details[0].Key() == ErrorDetailJobErrorReason {
				v, _ := ae.Details[0].Serialize()
				tag = string(v)
			}
			want := tc.reason
			if tc.reason == "invalidQuery" {
				want = ""
			}
			if err == nil || tag != want {
				t.Fatalf("want tag %q, got %q: %v", want, tag, err)
			}
		})
	}
}

// Configs jobs.query can't run fall back to jobs.insert.
func TestRunQueryJobsQueryFallback(t *testing.T) {
	if canUseJobsQuery(&bigquery.QueryConfig{DryRun: true}) {
		t.Error("dry runs must use jobs.insert")
	}
	if !canUseJobsQuery(&bigquery.QueryConfig{Labels: map[string]string{"k": "v"}, DisableQueryCache: true}) {
		t.Error("labels and cache settings work with jobs.query")
	}

	// newPagingServer fails on jobs.query requests.
	client := newPagingServer(t, 3)
	query := client.Query("SELECT x, s")
	query.UseLegacySQL = true
	opts := queryOptions{jobCreationMode: OptionValueJobCreationModeQuery}
	_, n, err := runQuery(context.Background(), client, query, false, opts, memory.DefaultAllocator)
	if err != nil || n != 3 || !strings.HasPrefix(query.JobID, "adbc-") {
		t.Fatalf("got %d rows, job %q: %v", n, query.JobID, err)
	}
}

func TestValidateJobCreationMode(t *testing.T) {
	for _, mode := range []string{"required", "query", "optional"} {
		if err := validateJobCreationMode(mode); err != nil {
			t.Errorf("%s: %v", mode, err)
		}
	}
	var ae adbc.Error
	if err := validateJobCreationMode("sometimes"); !errors.As(err, &ae) || ae.Code != adbc.StatusInvalidArgument {
		t.Errorf("want InvalidArgument, got %v", err)
	}
}

// A query whose context ends while it runs is cancelled.
func TestRunQueryCancelsJobWhenContextEnds(t *testing.T) {
	cancelled := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/cancel"):
			cancelled <- r.URL.Path
			_, _ = w.Write([]byte(`{}`))
		case r.Method == http.MethodPost:
			var job map[string]any
			_ = json.NewDecoder(r.Body).Decode(&job)
			job["status"] = map[string]string{"state": "RUNNING"}
			_ = json.NewEncoder(w).Encode(job)
		default:
			_, _ = w.Write([]byte(`{"status":{"state":"RUNNING"}}`))
		}
	}))
	defer srv.Close()
	client, err := bigquery.NewClient(context.Background(), "p", option.WithEndpoint(srv.URL+"/bigquery/v2/"), option.WithHTTPClient(srv.Client()), option.WithoutAuthentication())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	query := client.Query("SELECT 1")
	if _, _, err := runQuery(ctx, client, query, false, queryOptions{}, memory.DefaultAllocator); err == nil {
		t.Fatal("want an error")
	}
	select {
	case path := <-cancelled:
		if !strings.Contains(path, query.JobID) {
			t.Fatalf("cancelled %s, want job %s", path, query.JobID)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("job was not cancelled")
	}
}
