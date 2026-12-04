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
	"errors"
	"fmt"
	"math/big"
	"time"

	"cloud.google.com/go/bigquery"
	"cloud.google.com/go/civil"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/decimal256"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"google.golang.org/api/iterator"
)

const rowArrowBatchSize = 1000

// The Storage Read API tags these types with Arrow extension metadata.
// Row-based results carry the same tags so callers see one schema
// whichever path served the query.
var (
	storageDatetimeMeta  = arrow.NewMetadata([]string{"ARROW:extension:name"}, []string{"google:sqlType:datetime"})
	storageGeographyMeta = arrow.NewMetadata(
		[]string{"ARROW:extension:name", "ARROW:extension:metadata"},
		[]string{"google:sqlType:geography", `{"encoding": "WKT"}`})
	storageJSONMeta     = arrow.NewMetadata([]string{"ARROW:extension:name"}, []string{"google:sqlType:json"})
	storageIntervalMeta = arrow.NewMetadata([]string{"ARROW:extension:name"}, []string{"google:sqlType:interval"})
	storageRangeMeta    = arrow.NewMetadata([]string{"google:sqlType"}, []string{"range"})
)

// storageArrowSchema returns the Arrow schema the Storage Read API uses for
// a BigQuery result schema.
func storageArrowSchema(schema bigquery.Schema) (*arrow.Schema, error) {
	fields := make([]arrow.Field, len(schema))
	for i, fs := range schema {
		f, err := storageArrowField(fs)
		if err != nil {
			return nil, err
		}
		fields[i] = f
	}
	return arrow.NewSchema(fields, nil), nil
}

func storageArrowField(fs *bigquery.FieldSchema) (arrow.Field, error) {
	dt, md, err := storageArrowType(fs)
	if err != nil {
		return arrow.Field{}, err
	}
	if fs.Repeated {
		item := arrow.Field{Name: "item", Type: dt, Nullable: true, Metadata: md}
		return arrow.Field{Name: fs.Name, Type: arrow.ListOfField(item), Nullable: false}, nil
	}
	return arrow.Field{Name: fs.Name, Type: dt, Nullable: !fs.Required, Metadata: md}, nil
}

func storageArrowType(fs *bigquery.FieldSchema) (arrow.DataType, arrow.Metadata, error) {
	switch fs.Type {
	case bigquery.StringFieldType:
		return arrow.BinaryTypes.String, arrow.Metadata{}, nil
	case bigquery.BytesFieldType:
		return arrow.BinaryTypes.Binary, arrow.Metadata{}, nil
	case bigquery.IntegerFieldType:
		return arrow.PrimitiveTypes.Int64, arrow.Metadata{}, nil
	case bigquery.FloatFieldType:
		return arrow.PrimitiveTypes.Float64, arrow.Metadata{}, nil
	case bigquery.BooleanFieldType:
		return arrow.FixedWidthTypes.Boolean, arrow.Metadata{}, nil
	case bigquery.TimestampFieldType:
		return arrow.FixedWidthTypes.Timestamp_us, arrow.Metadata{}, nil
	case bigquery.DateFieldType:
		return arrow.FixedWidthTypes.Date32, arrow.Metadata{}, nil
	case bigquery.TimeFieldType:
		return arrow.FixedWidthTypes.Time64us, arrow.Metadata{}, nil
	case bigquery.DateTimeFieldType:
		return &arrow.TimestampType{Unit: arrow.Microsecond}, storageDatetimeMeta, nil
	case bigquery.NumericFieldType:
		return &arrow.Decimal128Type{Precision: 38, Scale: 9}, arrow.Metadata{}, nil
	case bigquery.BigNumericFieldType:
		return &arrow.Decimal256Type{Precision: 76, Scale: 38}, arrow.Metadata{}, nil
	case bigquery.GeographyFieldType:
		return arrow.BinaryTypes.String, storageGeographyMeta, nil
	case bigquery.JSONFieldType:
		return arrow.BinaryTypes.String, storageJSONMeta, nil
	case bigquery.IntervalFieldType:
		return arrow.FixedWidthTypes.MonthDayNanoInterval, storageIntervalMeta, nil
	case bigquery.RangeFieldType:
		if fs.RangeElementType == nil {
			return nil, arrow.Metadata{}, fmt.Errorf("RANGE field %s has no element type", fs.Name)
		}
		elem, _, err := storageArrowType(&bigquery.FieldSchema{Name: fs.Name, Type: fs.RangeElementType.Type})
		if err != nil {
			return nil, arrow.Metadata{}, err
		}
		return arrow.StructOf(
			arrow.Field{Name: "start", Type: elem, Nullable: true},
			arrow.Field{Name: "end", Type: elem, Nullable: true},
		), storageRangeMeta, nil
	case bigquery.RecordFieldType:
		children := make([]arrow.Field, len(fs.Schema))
		for i, child := range fs.Schema {
			f, err := storageArrowField(child)
			if err != nil {
				return nil, arrow.Metadata{}, err
			}
			children[i] = f
		}
		return arrow.StructOf(children...), arrow.Metadata{}, nil
	default:
		return nil, arrow.Metadata{}, fmt.Errorf("unsupported BigQuery type %s for field %s", fs.Type, fs.Name)
	}
}

func appendBQValue(b array.Builder, fs *bigquery.FieldSchema, v bigquery.Value) error {
	if !fs.Repeated {
		return appendBQScalar(b, fs, v)
	}
	lb, ok := b.(*array.ListBuilder)
	if !ok {
		return fmt.Errorf("field %s: expected list builder, got %T", fs.Name, b)
	}
	// BigQuery has no NULL arrays; a missing value is an empty list.
	vals, _ := v.([]bigquery.Value)
	lb.Append(true)
	elem := *fs
	elem.Repeated = false
	for _, x := range vals {
		if err := appendBQScalar(lb.ValueBuilder(), &elem, x); err != nil {
			return err
		}
	}
	return nil
}

func valueAs[T any](fs *bigquery.FieldSchema, v bigquery.Value) (T, error) {
	t, ok := v.(T)
	if !ok {
		return t, fmt.Errorf("field %s (%s): unexpected value type %T", fs.Name, fs.Type, v)
	}
	return t, nil
}

func appendBQScalar(b array.Builder, fs *bigquery.FieldSchema, v bigquery.Value) error {
	if v == nil {
		b.AppendNull()
		return nil
	}
	switch fs.Type {
	case bigquery.StringFieldType, bigquery.GeographyFieldType, bigquery.JSONFieldType:
		s, err := valueAs[string](fs, v)
		if err != nil {
			return err
		}
		b.(*array.StringBuilder).Append(s)
	case bigquery.BytesFieldType:
		s, err := valueAs[[]byte](fs, v)
		if err != nil {
			return err
		}
		b.(*array.BinaryBuilder).Append(s)
	case bigquery.IntegerFieldType:
		i, err := valueAs[int64](fs, v)
		if err != nil {
			return err
		}
		b.(*array.Int64Builder).Append(i)
	case bigquery.FloatFieldType:
		f, err := valueAs[float64](fs, v)
		if err != nil {
			return err
		}
		b.(*array.Float64Builder).Append(f)
	case bigquery.BooleanFieldType:
		x, err := valueAs[bool](fs, v)
		if err != nil {
			return err
		}
		b.(*array.BooleanBuilder).Append(x)
	case bigquery.TimestampFieldType:
		t, err := valueAs[time.Time](fs, v)
		if err != nil {
			return err
		}
		b.(*array.TimestampBuilder).Append(arrow.Timestamp(t.UnixMicro()))
	case bigquery.DateFieldType:
		d, err := valueAs[civil.Date](fs, v)
		if err != nil {
			return err
		}
		b.(*array.Date32Builder).Append(arrow.Date32FromTime(d.In(time.UTC)))
	case bigquery.TimeFieldType:
		t, err := valueAs[civil.Time](fs, v)
		if err != nil {
			return err
		}
		us := (int64(t.Hour)*3600+int64(t.Minute)*60+int64(t.Second))*1_000_000 + int64(t.Nanosecond)/1000
		b.(*array.Time64Builder).Append(arrow.Time64(us))
	case bigquery.DateTimeFieldType:
		dt, err := valueAs[civil.DateTime](fs, v)
		if err != nil {
			return err
		}
		b.(*array.TimestampBuilder).Append(arrow.Timestamp(dt.In(time.UTC).UnixMicro()))
	case bigquery.NumericFieldType:
		r, err := valueAs[*big.Rat](fs, v)
		if err != nil {
			return err
		}
		b.(*array.Decimal128Builder).Append(decimal128.FromBigInt(scaledRat(r, 9)))
	case bigquery.BigNumericFieldType:
		r, err := valueAs[*big.Rat](fs, v)
		if err != nil {
			return err
		}
		b.(*array.Decimal256Builder).Append(decimal256.FromBigInt(scaledRat(r, 38)))
	case bigquery.IntervalFieldType:
		iv, err := valueAs[*bigquery.IntervalValue](fs, v)
		if err != nil {
			return err
		}
		secs := (int64(iv.Hours)*60+int64(iv.Minutes))*60 + int64(iv.Seconds)
		b.(*array.MonthDayNanoIntervalBuilder).Append(arrow.MonthDayNanoInterval{
			Months:      iv.Years*12 + iv.Months,
			Days:        iv.Days,
			Nanoseconds: secs*1_000_000_000 + int64(iv.SubSecondNanos),
		})
	case bigquery.RangeFieldType:
		rv, err := valueAs[*bigquery.RangeValue](fs, v)
		if err != nil {
			return err
		}
		sb := b.(*array.StructBuilder)
		sb.Append(true)
		elem := &bigquery.FieldSchema{Name: fs.Name, Type: fs.RangeElementType.Type}
		if err := appendBQScalar(sb.FieldBuilder(0), elem, rv.Start); err != nil {
			return err
		}
		return appendBQScalar(sb.FieldBuilder(1), elem, rv.End)
	case bigquery.RecordFieldType:
		vals, err := valueAs[[]bigquery.Value](fs, v)
		if err != nil {
			return err
		}
		if len(vals) != len(fs.Schema) {
			return fmt.Errorf("field %s: got %d values for %d record fields", fs.Name, len(vals), len(fs.Schema))
		}
		sb := b.(*array.StructBuilder)
		sb.Append(true)
		for i, child := range fs.Schema {
			if err := appendBQValue(sb.FieldBuilder(i), child, vals[i]); err != nil {
				return err
			}
		}
	default:
		return fmt.Errorf("unsupported BigQuery type %s for field %s", fs.Type, fs.Name)
	}
	return nil
}

// scaledRat returns r * 10^scale as an integer. BigQuery values never have
// more fractional digits than the type's scale, so this is exact.
func scaledRat(r *big.Rat, scale int64) *big.Int {
	n := new(big.Int).Mul(r.Num(), new(big.Int).Exp(big.NewInt(10), big.NewInt(scale), nil))
	return n.Quo(n, r.Denom())
}

// rowArrowIterator serves a row-based bigquery.RowIterator as an Arrow IPC
// stream: the schema message once, then one record batch message per Next.
type rowArrowIterator struct {
	iter             *bigquery.RowIterator
	schema           bigquery.Schema
	arrowSchema      *arrow.Schema
	serializedSchema []byte
	alloc            memory.Allocator
	pending          []bigquery.Value
	done             bool
}

func newRowArrowIterator(iter *bigquery.RowIterator, alloc memory.Allocator) (*rowArrowIterator, error) {
	it := &rowArrowIterator{iter: iter, alloc: alloc}
	// Rows from jobs.query only expose their schema after the first Next.
	var first []bigquery.Value
	switch err := iter.Next(&first); {
	case errors.Is(err, iterator.Done):
		it.done = true
	case err != nil:
		return nil, err
	default:
		it.pending = first
	}
	it.schema = iter.Schema

	arrowSchema, err := storageArrowSchema(it.schema)
	if err != nil {
		return nil, err
	}
	it.arrowSchema = arrowSchema
	payload := ipc.GetSchemaPayload(arrowSchema, alloc)
	defer payload.Release()
	var buf bytes.Buffer
	if _, err := payload.WritePayload(&buf); err != nil {
		return nil, err
	}
	it.serializedSchema = buf.Bytes()
	return it, nil
}

func (it *rowArrowIterator) Next() (*bigquery.ArrowRecordBatch, error) {
	if it.done && it.pending == nil {
		return nil, iterator.Done
	}
	bldr := array.NewRecordBuilder(it.alloc, it.arrowSchema)
	defer bldr.Release()

	n := 0
	appendRow := func(row []bigquery.Value) error {
		if len(row) != len(it.schema) {
			return fmt.Errorf("got %d values for %d columns", len(row), len(it.schema))
		}
		for i, fs := range it.schema {
			if err := appendBQValue(bldr.Field(i), fs, row[i]); err != nil {
				return err
			}
		}
		n++
		return nil
	}
	if it.pending != nil {
		if err := appendRow(it.pending); err != nil {
			return nil, err
		}
		it.pending = nil
	}
	for !it.done && n < rowArrowBatchSize {
		var row []bigquery.Value
		err := it.iter.Next(&row)
		if errors.Is(err, iterator.Done) {
			it.done = true
			break
		}
		if err != nil {
			return nil, err
		}
		if err := appendRow(row); err != nil {
			return nil, err
		}
	}
	if n == 0 {
		return nil, iterator.Done
	}

	rec := bldr.NewRecordBatch()
	defer rec.Release()
	payload, err := ipc.GetRecordBatchPayload(rec, ipc.WithAllocator(it.alloc))
	if err != nil {
		return nil, err
	}
	defer payload.Release()
	var buf bytes.Buffer
	if _, err := payload.WritePayload(&buf); err != nil {
		return nil, err
	}
	return &bigquery.ArrowRecordBatch{Data: buf.Bytes(), Schema: it.serializedSchema}, nil
}

func (it *rowArrowIterator) Schema() bigquery.Schema {
	return it.schema
}

func (it *rowArrowIterator) SerializedArrowSchema() []byte {
	return it.serializedSchema
}

func (it *rowArrowIterator) empty() bool {
	return it.done && it.pending == nil
}
