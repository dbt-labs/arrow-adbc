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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"testing"

	"cloud.google.com/go/bigquery"
	"cloud.google.com/go/bigquery/storage/apiv1/storagepb"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/googleapis/gax-go/v2"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/iterator"
	"google.golang.org/api/option"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// fakeReadClient serves rowsPerStream rows per stream, one row per response.
// Each stream fails once with failCode after its first row.
type fakeReadClient struct {
	streams       int
	rowsPerStream int64
	failCode      codes.Code

	mu      sync.Mutex
	session *storagepb.CreateReadSessionRequest
	failed  map[string]bool
	offsets []int64
}

func (f *fakeReadClient) CreateReadSession(_ context.Context, req *storagepb.CreateReadSessionRequest, _ ...gax.CallOption) (*storagepb.ReadSession, error) {
	f.session = req
	s := &storagepb.ReadSession{
		Schema: &storagepb.ReadSession_ArrowSchema{ArrowSchema: &storagepb.ArrowSchema{SerializedSchema: []byte("schema")}},
	}
	for i := range f.streams {
		s.Streams = append(s.Streams, &storagepb.ReadStream{Name: string(rune('a' + i))})
	}
	return s, nil
}

func (f *fakeReadClient) ReadRows(_ context.Context, req *storagepb.ReadRowsRequest, _ ...gax.CallOption) (storagepb.BigQueryRead_ReadRowsClient, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.offsets = append(f.offsets, req.GetOffset())
	fail := f.failCode != codes.OK && !f.failed[req.GetReadStream()]
	if fail {
		if f.failed == nil {
			f.failed = map[string]bool{}
		}
		f.failed[req.GetReadStream()] = true
	}
	return &fakeRowStream{next: req.GetOffset(), end: f.rowsPerStream, fail: fail, code: f.failCode}, nil
}

type fakeRowStream struct {
	grpc.ClientStream
	next, end int64
	fail      bool
	code      codes.Code
	sent      int
}

func (s *fakeRowStream) Recv() (*storagepb.ReadRowsResponse, error) {
	if s.fail && s.sent == 1 {
		return nil, status.Error(s.code, "injected")
	}
	if s.next >= s.end {
		return nil, io.EOF
	}
	s.next++
	s.sent++
	return &storagepb.ReadRowsResponse{
		RowCount: 1,
		Rows:     &storagepb.ReadRowsResponse_ArrowRecordBatch{ArrowRecordBatch: &storagepb.ArrowRecordBatch{SerializedRecordBatch: []byte("batch")}},
	}, nil
}

func drain(t *testing.T, it bigquery.ArrowIterator) (int, error) {
	t.Helper()
	n := 0
	for {
		batch, err := it.Next()
		if errors.Is(err, iterator.Done) {
			return n, nil
		}
		if err != nil {
			return n, err
		}
		require.Equal(t, []byte("schema"), batch.Schema)
		n++
	}
}

func TestStorageArrowIterator(t *testing.T) {
	table := &bigquery.Table{ProjectID: "dp", DatasetID: "d", TableID: "t"}

	t.Run("reads every stream and resumes after retryable errors", func(t *testing.T) {
		rc := &fakeReadClient{streams: 3, rowsPerStream: 4, failCode: codes.Unavailable}
		it, err := newStorageArrowIterator(context.Background(), rc, "p", table, nil, false)
		require.NoError(t, err)
		n, err := drain(t, it)
		require.NoError(t, err)
		require.Equal(t, 12, n)
		require.Equal(t, "projects/p", rc.session.GetParent())
		require.Equal(t, "projects/dp/datasets/d/tables/t", rc.session.GetReadSession().GetTable())
		require.Equal(t, storagepb.DataFormat_ARROW, rc.session.GetReadSession().GetDataFormat())
		require.EqualValues(t, 0, rc.session.GetMaxStreamCount())
		require.EqualValues(t, runtime.GOMAXPROCS(0), rc.session.GetPreferredMinStreamCount())
		require.ElementsMatch(t, []int64{0, 0, 0, 1, 1, 1}, rc.offsets)
	})

	t.Run("ordered results use one stream", func(t *testing.T) {
		rc := &fakeReadClient{streams: 1, rowsPerStream: 2}
		it, err := newStorageArrowIterator(context.Background(), rc, "p", table, nil, true)
		require.NoError(t, err)
		_, err = drain(t, it)
		require.NoError(t, err)
		require.EqualValues(t, 1, rc.session.GetMaxStreamCount())
		require.EqualValues(t, 0, rc.session.GetPreferredMinStreamCount())
	})

	t.Run("returns other errors", func(t *testing.T) {
		rc := &fakeReadClient{streams: 2, rowsPerStream: 4, failCode: codes.PermissionDenied}
		it, err := newStorageArrowIterator(context.Background(), rc, "p", table, nil, false)
		require.NoError(t, err)
		_, err = drain(t, it)
		require.Equal(t, codes.PermissionDenied, status.Code(errors.Unwrap(err)))

	})

	t.Run("no streams", func(t *testing.T) {
		it, err := newStorageArrowIterator(context.Background(), &fakeReadClient{}, "p", table, nil, false)
		require.NoError(t, err)
		n, err := drain(t, it)
		require.NoError(t, err)
		require.Zero(t, n)
	})
}

// The IPC reader returns iterator errors instead of panicking.
func TestArrowIteratorReaderReturnsErrors(t *testing.T) {
	rc := &fakeReadClient{streams: 1, rowsPerStream: 4, failCode: codes.PermissionDenied}
	it, err := newStorageArrowIterator(context.Background(), rc, "p", &bigquery.Table{ProjectID: "p", DatasetID: "d", TableID: "t"}, nil, false)
	require.NoError(t, err)
	_, err = io.ReadAll(&arrowIteratorReader{it: it})
	require.Equal(t, codes.PermissionDenied, status.Code(errors.Unwrap(err)))
}

// Large results from jobs.insert read the destination table from the insert
// response, without another jobs.get.
func TestRunQueryReadsDestinationTableWithStorage(t *testing.T) {
	const totalRows = inlineRowLimit + 1
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/jobs"):
			var job map[string]any
			require.NoError(t, json.NewDecoder(r.Body).Decode(&job))
			job["configuration"].(map[string]any)["query"].(map[string]any)["destinationTable"] = map[string]string{"projectId": "dp", "datasetId": "d", "tableId": "t"}
			job["status"] = map[string]string{"state": "DONE"}
			require.NoError(t, json.NewEncoder(w).Encode(job))
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/queries/"):
			_, _ = fmt.Fprintf(w, `{"jobComplete":true,"schema":{"fields":[{"name":"x","type":"INTEGER"}]},"totalRows":"%d"}`, totalRows)
		default:
			t.Errorf("unexpected BigQuery request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()
	client, err := bigquery.NewClient(context.Background(), "p", option.WithEndpoint(srv.URL+"/bigquery/v2/"), option.WithHTTPClient(srv.Client()), option.WithoutAuthentication())
	require.NoError(t, err)
	defer client.Close()

	rc := &fakeReadClient{streams: 2, rowsPerStream: 3}
	opts := queryOptions{storage: &storageReader{client: client, readClient: func(context.Context) (readRowsClient, error) { return rc, nil }}}
	it, n, err := runQuery(context.Background(), client, client.Query("SELECT x FROM t ORDER BY x"), false, opts, memory.DefaultAllocator)
	require.NoError(t, err)
	require.EqualValues(t, totalRows, n)
	got, err := drain(t, it)
	require.NoError(t, err)
	require.Equal(t, 6, got)
	require.Equal(t, "projects/dp/datasets/d/tables/t", rc.session.GetReadSession().GetTable())
	require.EqualValues(t, 1, rc.session.GetMaxStreamCount())
}
