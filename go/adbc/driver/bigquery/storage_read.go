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
	"errors"
	"fmt"
	"io"
	"runtime"
	"strings"

	"cloud.google.com/go/bigquery"
	"cloud.google.com/go/bigquery/storage/apiv1/storagepb"
	"github.com/googleapis/gax-go/v2"
	"golang.org/x/sync/errgroup"
	"google.golang.org/api/iterator"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// readRowsClient is the part of the Storage Read API client the driver uses.
type readRowsClient interface {
	CreateReadSession(context.Context, *storagepb.CreateReadSessionRequest, ...gax.CallOption) (*storagepb.ReadSession, error)
	ReadRows(context.Context, *storagepb.ReadRowsRequest, ...gax.CallOption) (storagepb.BigQueryRead_ReadRowsClient, error)
}

// storageReader reads a finished query job's results with the Storage Read
// API.
type storageReader struct {
	// client must have the Storage Read API enabled. It reads scripts, whose
	// results live in a child job.
	client     *bigquery.Client
	readClient func(context.Context) (readRowsClient, error)
}

func (s *storageReader) read(ctx context.Context, job *bigquery.Job, sql string, schema bigquery.Schema) (bigquery.ArrowIterator, error) {
	dst := destinationTable(job)
	if dst == nil {
		// Jobs from jobs.query don't include their configuration.
		full, err := s.client.JobFromProject(ctx, job.ProjectID(), job.ID(), job.Location())
		if err != nil {
			return nil, err
		}
		if dst = destinationTable(full); dst == nil {
			// Scripts have no destination table. The library finds the child
			// job that holds the results.
			iter, err := full.Read(ctx)
			if err != nil {
				return nil, err
			}
			if !iter.IsAccelerated() {
				return nil, fmt.Errorf("Storage API is not available for query: %s", jobLink(job))
			}
			return iter.ArrowIterator()
		}
	}
	if s.readClient == nil {
		return nil, fmt.Errorf("Storage API is not available for query: %s", jobLink(job))
	}
	rc, err := s.readClient(ctx)
	if err != nil {
		return nil, err
	}
	return newStorageArrowIterator(ctx, rc, job.ProjectID(), dst, schema, hasOrderedResults(sql))
}

func destinationTable(job *bigquery.Job) *bigquery.Table {
	cfg, err := job.Config()
	if err != nil {
		return nil
	}
	if qcfg, ok := cfg.(*bigquery.QueryConfig); ok {
		return qcfg.Dst
	}
	return nil
}

// storageArrowIterator reads every stream of a read session in parallel.
// Batches from different streams interleave, which is fine because ordered
// results use a single stream.
type storageArrowIterator struct {
	schema           bigquery.Schema
	serializedSchema []byte
	batches          chan *bigquery.ArrowRecordBatch
	// err is set before batches closes.
	err error
}

func newStorageArrowIterator(ctx context.Context, rc readRowsClient, projectID string, table *bigquery.Table, schema bigquery.Schema, ordered bool) (*storageArrowIterator, error) {
	tableID, err := table.Identifier(bigquery.StorageAPIResourceID)
	if err != nil {
		return nil, err
	}
	workers := runtime.GOMAXPROCS(0)
	req := &storagepb.CreateReadSessionRequest{
		Parent: "projects/" + projectID,
		ReadSession: &storagepb.ReadSession{
			Table:      tableID,
			DataFormat: storagepb.DataFormat_ARROW,
		},
	}
	if ordered {
		req.MaxStreamCount = 1
	} else {
		req.PreferredMinStreamCount = int32(workers)
	}
	// The Storage Read API sends batches up to 128MB.
	session, err := rc.CreateReadSession(ctx, req, gax.WithGRPCOptions(grpc.MaxCallRecvMsgSize(129*1024*1024)))
	if err != nil {
		return nil, err
	}

	it := &storageArrowIterator{
		schema:           schema,
		serializedSchema: session.GetArrowSchema().GetSerializedSchema(),
		batches:          make(chan *bigquery.ArrowRecordBatch, workers+1),
	}
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(workers)
	go func() {
		for _, stream := range session.GetStreams() {
			name := stream.GetName()
			g.Go(func() error { return it.readStream(ctx, rc, name) })
		}
		it.err = g.Wait()
		close(it.batches)
	}()
	return it, nil
}

func (it *storageArrowIterator) readStream(ctx context.Context, rc readRowsClient, stream string) error {
	var bo gax.Backoff
	var offset int64
	for {
		rows, err := rc.ReadRows(ctx, &storagepb.ReadRowsRequest{ReadStream: stream, Offset: offset})
		if err == nil {
			err = it.consume(ctx, rows, stream, &offset)
			if errors.Is(err, io.EOF) {
				return nil
			}
		}
		if ctx.Err() != nil || !retryableReadErr(err) {
			return fmt.Errorf("failed to read rows on stream %s: %w", stream, err)
		}
		if err := gax.Sleep(ctx, bo.Pause()); err != nil {
			return err
		}
	}
}

func (it *storageArrowIterator) consume(ctx context.Context, rows storagepb.BigQueryRead_ReadRowsClient, stream string, offset *int64) error {
	for {
		r, err := rows.Recv()
		if err != nil {
			return err
		}
		if r.GetRowCount() == 0 {
			continue
		}
		*offset += r.GetRowCount()
		batch := &bigquery.ArrowRecordBatch{
			PartitionID: stream,
			Schema:      it.serializedSchema,
			Data:        r.GetArrowRecordBatch().GetSerializedRecordBatch(),
		}
		select {
		case it.batches <- batch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func retryableReadErr(err error) bool {
	switch status.Code(err) {
	case codes.Aborted, codes.Canceled, codes.DeadlineExceeded, codes.Internal, codes.Unavailable:
		return true
	}
	return false
}

func (it *storageArrowIterator) Next() (*bigquery.ArrowRecordBatch, error) {
	batch, ok := <-it.batches
	if !ok {
		if it.err != nil {
			return nil, it.err
		}
		return nil, iterator.Done
	}
	return batch, nil
}

func (it *storageArrowIterator) Schema() bigquery.Schema {
	return it.schema
}

func (it *storageArrowIterator) SerializedArrowSchema() []byte {
	return it.serializedSchema
}

// hasOrderedResults reports whether the outermost query has an ORDER BY,
// which needs a single stream to keep row order. Copied from the library's
// internal/query package.
func hasOrderedResults(sql string) bool {
	cleanedQuery := strings.TrimSpace(sql)
	if !strings.HasPrefix(cleanedQuery, "(") {
		cleanedQuery = "(" + cleanedQuery + ")"
	}
	root := &qnode{query: cleanedQuery, children: []*qnode{}}
	curNode := root
	indexStack := []int{}
	nodeStack := []*qnode{}
	for i, c := range cleanedQuery {
		if c == '(' {
			indexStack = append(indexStack, i)
			nextNode := &qnode{children: []*qnode{}}
			curNode.children = append(curNode.children, nextNode)
			nodeStack = append(nodeStack, curNode)
			curNode = nextNode
		}
		if c == ')' {
			if len(indexStack) == 0 {
				// unbalanced
				return false
			}
			start := indexStack[len(indexStack)-1]
			indexStack = indexStack[:len(indexStack)-1]

			curNode.query = cleanedQuery[start+1 : i]

			curNode = nodeStack[len(nodeStack)-1]
			nodeStack = nodeStack[:len(nodeStack)-1]
		}
	}
	curNode = root.children[0]
	q := curNode.query
	for _, c := range curNode.children {
		q = strings.Replace(q, c.query, "", 1)
	}
	return strings.Contains(strings.ToUpper(q), "ORDER BY")
}

type qnode struct {
	query    string
	children []*qnode
}
