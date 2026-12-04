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
	"fmt"

	"cloud.google.com/go/bigquery"
)

// storageReader reads a finished query job's results with the Storage Read
// API.
type storageReader struct {
	// client must have the Storage Read API enabled.
	client *bigquery.Client
}

func (s *storageReader) read(ctx context.Context, job *bigquery.Job) (bigquery.ArrowIterator, error) {
	// job came from a client without the Storage Read API. Fetch it again
	// with client.
	full, err := s.client.JobFromProject(ctx, job.ProjectID(), job.ID(), job.Location())
	if err != nil {
		return nil, err
	}
	iter, err := full.Read(ctx)
	if err != nil {
		return nil, err
	}
	if !iter.IsAccelerated() {
		return nil, fmt.Errorf("Storage API is not available for query: %s", jobLink(job))
	}
	return iter.ArrowIterator()
}
