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
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"cloud.google.com/go/bigquery"
	"cloud.google.com/go/civil"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"
)

func newPagingServer(t *testing.T, totalRows int) *bigquery.Client {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		switch {
		case r.Method == http.MethodPost && strings.HasSuffix(r.URL.Path, "/jobs"):
			var job map[string]any
			require.NoError(t, json.NewDecoder(r.Body).Decode(&job))
			job["status"] = map[string]string{"state": "DONE"}
			require.NoError(t, json.NewEncoder(w).Encode(job))
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/jobs/"):
			id := r.URL.Path[strings.LastIndex(r.URL.Path, "/")+1:]
			_, _ = fmt.Fprintf(w, `{"jobReference":{"projectId":"p","jobId":%q},"configuration":{"query":{"query":"SELECT x, s"}},"status":{"state":"DONE"}}`, id)
		case r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/queries/"):
			q := r.URL.Query()
			start, _ := strconv.Atoi(q.Get("pageToken"))
			size, _ := strconv.Atoi(q.Get("maxResults"))
			if q.Has("maxResults") && size == 0 {
				start = totalRows
			}
			end := min(start+size, totalRows)
			rows := make([]string, 0, max(end-start, 0))
			for i := start; i < end; i++ {
				rows = append(rows, fmt.Sprintf(`{"f":[{"v":"%d"},{"v":"s%d"}]}`, i+1, i+1))
			}
			token := ""
			if end < totalRows && size > 0 {
				token = strconv.Itoa(end)
			}
			_, _ = fmt.Fprintf(w, `{"jobComplete":true,"schema":{"fields":[{"name":"x","type":"INTEGER"},{"name":"s","type":"STRING"}]},"totalRows":"%d","pageToken":%q,"rows":[%s]}`,
				totalRows, token, strings.Join(rows, ","))
		default:
			t.Errorf("unexpected BigQuery request: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(srv.Close)

	client, err := bigquery.NewClient(context.Background(), "p", option.WithEndpoint(srv.URL+"/bigquery/v2/"), option.WithHTTPClient(srv.Client()), option.WithoutAuthentication())
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	return client
}

// Results up to inlineRowLimit are read inline across every page, even when a
// Storage Read client is available. They used to stop after the first 1000 rows.
func TestRunQueryReadsEveryInlinePage(t *testing.T) {
	const totalRows = 2500
	for _, withStorage := range []bool{false, true} {
		t.Run(fmt.Sprintf("storage=%v", withStorage), func(t *testing.T) {
			client := newPagingServer(t, totalRows)
			var opts queryOptions
			if withStorage {
				opts.storage = &storageReader{client: client}
			}

			it, n, err := runQuery(context.Background(), client, client.Query("SELECT x, s"), false, opts, memory.DefaultAllocator)
			require.NoError(t, err)
			require.EqualValues(t, totalRows, n)

			rdr, err := ipcReaderFromArrowIterator(it, memory.DefaultAllocator)
			require.NoError(t, err)
			defer rdr.Release()
			require.True(t, rdr.Schema().Field(0).Type.ID() == arrow.INT64)
			require.True(t, rdr.Schema().Field(1).Type.ID() == arrow.STRING)

			got, last := 0, int64(0)
			for rdr.Next() {
				rec := rdr.RecordBatch()
				got += int(rec.NumRows())
				last = rec.Column(0).(*array.Int64).Value(int(rec.NumRows()) - 1)
			}
			require.NoError(t, rdr.Err())
			require.Equal(t, totalRows, got)
			require.EqualValues(t, totalRows, last)
		})
	}
}

// Larger results go to the Storage Read client. This one has Storage Read
// disabled, so reaching it fails with a known error.
func TestRunQueryUsesStorageAboveInlineLimit(t *testing.T) {
	client := newPagingServer(t, inlineRowLimit+1)
	opts := queryOptions{storage: &storageReader{client: client}}
	_, _, err := runQuery(context.Background(), client, client.Query("SELECT x, s"), false, opts, memory.DefaultAllocator)
	require.ErrorContains(t, err, "Storage API is not available")
}

func TestAppendBQScalar(t *testing.T) {
	cases := []struct {
		fs   *bigquery.FieldSchema
		v    bigquery.Value
		want string
	}{
		{&bigquery.FieldSchema{Type: bigquery.StringFieldType}, "a", `["a"]`},
		{&bigquery.FieldSchema{Type: bigquery.NumericFieldType}, big.NewRat(-12345, 100), `["-123.45"]`},
		{&bigquery.FieldSchema{Type: bigquery.TimeFieldType}, civil.Time{Hour: 1, Minute: 2, Second: 3, Nanosecond: 4000}, `["01:02:03.000004"]`},
		{&bigquery.FieldSchema{Type: bigquery.DateTimeFieldType}, civil.DateTime{Date: civil.Date{Year: 2024, Month: 2, Day: 3}, Time: civil.Time{Hour: 4}}, `["2024-02-03T04:00:00"]`},
		{&bigquery.FieldSchema{Type: bigquery.IntervalFieldType}, &bigquery.IntervalValue{Years: 1, Months: 2, Days: 3, Seconds: 4}, `[{"months":14,"days":3,"nanoseconds":4000000000}]`},
		{&bigquery.FieldSchema{Type: bigquery.IntegerFieldType, Repeated: true}, nil, `[[]]`},
	}
	for _, tc := range cases {
		t.Run(string(tc.fs.Type), func(t *testing.T) {
			f, err := storageArrowField(tc.fs)
			require.NoError(t, err)
			b := array.NewBuilder(memory.DefaultAllocator, f.Type)
			defer b.Release()
			require.NoError(t, appendBQValue(b, tc.fs, tc.v))
			arr := b.NewArray()
			defer arr.Release()
			got, err := json.Marshal(arr)
			require.NoError(t, err)
			require.Equal(t, tc.want, string(got))
		})
	}
}

func TestAppendBQScalarReturnsErrors(t *testing.T) {
	_, err := storageArrowField(&bigquery.FieldSchema{Name: "x", Type: "NOPE"})
	require.ErrorContains(t, err, "unsupported BigQuery type")

	fs := &bigquery.FieldSchema{Name: "x", Type: bigquery.IntegerFieldType}
	b := array.NewInt64Builder(memory.DefaultAllocator)
	defer b.Release()
	require.ErrorContains(t, appendBQValue(b, fs, "not an int"), "unexpected value type string")
}
