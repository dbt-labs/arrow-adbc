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

package snowflake

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/apache/arrow-adbc/go/adbc"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/snowflakedb/gosnowflake"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
)

const (
	MetadataKeySnowflakeType    = "SNOWFLAKE_TYPE"
	MetadataKeySnowflakeQueryID = "SNOWFLAKE_QUERY_ID"

	// DML counts the server reports for the statement. A key is absent when the
	// server did not report that count, which is not the same as a count of 0.
	MetadataKeySnowflakeNumRowsInserted  = "SNOWFLAKE:num_rows_inserted"
	MetadataKeySnowflakeNumRowsDeleted   = "SNOWFLAKE:num_rows_deleted"
	MetadataKeySnowflakeNumRowsUpdated   = "SNOWFLAKE:num_rows_updated"
	MetadataKeySnowflakeNumDmlDuplicates = "SNOWFLAKE:num_dml_duplicates"
)

// Add the DML counts the loader reports to meta, leaving out the ones the
// server did not send.
func addStatsMetadata(meta map[string]string, ld gosnowflake.ArrowStreamLoader) bool {
	p, ok := ld.(gosnowflake.QueryResultStatsProvider)
	if !ok {
		return false
	}

	addStat := func(key string, stat func() (int64, bool)) {
		if n, ok := stat(); ok {
			meta[key] = strconv.FormatInt(n, 10)
		}
	}

	addStat(MetadataKeySnowflakeNumRowsInserted, p.NumRowsInserted)
	addStat(MetadataKeySnowflakeNumRowsDeleted, p.NumRowsDeleted)
	addStat(MetadataKeySnowflakeNumRowsUpdated, p.NumRowsUpdated)
	addStat(MetadataKeySnowflakeNumDmlDuplicates, p.NumDmlDuplicates)
	return true
}

func identCol(_ context.Context, a arrow.Array) (arrow.Array, error) {
	a.Retain()
	return a, nil
}

type recordTransformer = func(context.Context, arrow.RecordBatch) (arrow.RecordBatch, error)
type colTransformer = func(context.Context, arrow.Array) (arrow.Array, error)

func getRecTransformer(sc *arrow.Schema, tr []colTransformer) recordTransformer {
	return func(ctx context.Context, r arrow.RecordBatch) (arrow.RecordBatch, error) {
		if len(tr) != int(r.NumCols()) {
			return nil, adbc.Error{
				Msg:  "mismatch in record cols and transformers",
				Code: adbc.StatusInvalidState,
			}
		}

		var (
			err  error
			cols = make([]arrow.Array, r.NumCols())
		)
		for i, col := range r.Columns() {
			if cols[i], err = tr[i](ctx, col); err != nil {
				return nil, errToAdbcErr(adbc.StatusInternal, err)
			}
			defer cols[i].Release()
		}

		return array.NewRecordBatch(sc, cols, r.NumRows()), nil
	}
}

func getTransformer(sc *arrow.Schema, ld gosnowflake.ArrowStreamLoader, useHighPrecision bool, timeOpts timeOptions) (*arrow.Schema, recordTransformer) {
	types := ld.RowTypes()

	fields := make([]arrow.Field, len(sc.Fields()))
	transformers := make([]func(context.Context, arrow.Array) (arrow.Array, error), len(sc.Fields()))
	for i, f := range sc.Fields() {
		srcMeta := types[i]
		if timeOpts.keepsNativeEncoding(srcMeta.Type) {
			transformers[i] = identCol
			fields[i] = f
			continue
		}
		switch strings.ToUpper(srcMeta.Type) {
		case "FIXED":
			switch f.Type.ID() {
			case arrow.DECIMAL, arrow.DECIMAL256:
				if useHighPrecision {
					transformers[i] = identCol
				} else {
					if srcMeta.Scale == 0 {
						f.Type = arrow.PrimitiveTypes.Int64
					} else {
						f.Type = arrow.PrimitiveTypes.Float64
					}
					dt := f.Type
					transformers[i] = func(ctx context.Context, a arrow.Array) (arrow.Array, error) {
						return compute.CastArray(ctx, a, compute.UnsafeCastOptions(dt))
					}
				}
			default:
				if useHighPrecision {
					dt := &arrow.Decimal128Type{
						Precision: int32(srcMeta.Precision),
						Scale:     int32(srcMeta.Scale),
					}
					f.Type = dt
					transformers[i] = func(ctx context.Context, a arrow.Array) (arrow.Array, error) {
						return integerToDecimal128(ctx, a, dt)
					}
				} else {
					if srcMeta.Scale != 0 {
						f.Type = arrow.PrimitiveTypes.Float64
						// For precisions of 16, 17 and 18, a conversion from int64 to float64 fails with an error
						// So for these precisions, we instead convert first to a decimal128 and then to a float64.
						if srcMeta.Precision > 15 && srcMeta.Precision < 19 {
							transformers[i] = func(ctx context.Context, a arrow.Array) (arrow.Array, error) {
								result, err := integerToDecimal128(ctx, a, &arrow.Decimal128Type{
									Precision: int32(srcMeta.Precision),
									Scale:     int32(srcMeta.Scale),
								})
								if err != nil {
									return nil, err
								}
								defer result.Release()
								return compute.CastArray(ctx, result, compute.UnsafeCastOptions(f.Type))
							}
						} else {
							// For precisions less than 16, we can simply scale the integer value appropriately
							transformers[i] = func(ctx context.Context, a arrow.Array) (arrow.Array, error) {
								result, err := compute.Divide(ctx, compute.ArithmeticOptions{NoCheckOverflow: true},
									&compute.ArrayDatum{Value: a.Data()},
									compute.NewDatum(math.Pow10(int(srcMeta.Scale))))
								if err != nil {
									return nil, err
								}
								defer result.Release()
								return result.(*compute.ArrayDatum).MakeArray(), nil
							}
						}
					} else {
						f.Type = arrow.PrimitiveTypes.Int64
						transformers[i] = func(ctx context.Context, a arrow.Array) (arrow.Array, error) {
							return compute.CastArray(ctx, a, compute.SafeCastOptions(arrow.PrimitiveTypes.Int64))
						}
					}
				}
			}
		case "TIME":
			dt := timeOpts.timeType(srcMeta.Scale)
			f.Type = dt
			scale := srcMeta.Scale
			transformers[i] = func(ctx context.Context, a arrow.Array) (arrow.Array, error) {
				return convertTimes(ctx, a, dt, scale)
			}
		case "TIMESTAMP_NTZ", "TIMESTAMP_LTZ":
			dt := &arrow.TimestampType{Unit: timeOpts.timestampUnit(srcMeta.Scale)}
			if strings.ToUpper(srcMeta.Type) == "TIMESTAMP_LTZ" {
				dt.TimeZone = "UTC"
			}
			f.Type = dt
			scale := srcMeta.Scale
			transformers[i] = func(ctx context.Context, a arrow.Array) (arrow.Array, error) {
				return convertTimestamps(ctx, a, dt, scale, timeOpts.maxTimestampPrecision)
			}
		case "TIMESTAMP_TZ":
			// we convert each value to UTC since we have timezone information
			// with the data that lets us do so.
			dt := &arrow.TimestampType{TimeZone: "UTC", Unit: timeOpts.timestampUnit(srcMeta.Scale)}
			f.Type = timeOpts.timestampTZType(dt)
			scale := srcMeta.Scale
			transformers[i] = func(ctx context.Context, a arrow.Array) (arrow.Array, error) {
				return convertTimestampTZs(ctx, a, dt, scale, timeOpts)
			}
		default:
			transformers[i] = identCol
		}

		fields[i] = f
	}

	meta := sc.Metadata().ToMap()
	if _, ok := meta[MetadataKeySnowflakeQueryID]; !ok {
		meta[MetadataKeySnowflakeQueryID] = ld.QueryID()
	}
	addStatsMetadata(meta, ld)

	finalMeta := arrow.MetadataFrom(meta)
	out := arrow.NewSchema(fields, &finalMeta)

	return out, getRecTransformer(out, transformers)
}

// timeOptions controls how TIME and TIMESTAMP_* values are converted.
type timeOptions struct {
	maxTimestampPrecision MaxTimestampPrecision
	// See OptionLosslessTimeUnit.
	losslessTimeUnit bool
	// See OptionTimestampTZWithOffset.
	timestampTZWithOffset bool
	// See OptionNativeTemporalEncoding.
	nativeTemporalEncoding bool
}

// set sets OptionLosslessTimeUnit, OptionTimestampTZWithOffset or
// OptionNativeTemporalEncoding.
func (o *timeOptions) set(key, value string) error {
	var enabled bool
	switch value {
	case adbc.OptionValueEnabled:
		enabled = true
	case adbc.OptionValueDisabled:
		enabled = false
	default:
		return adbc.Error{
			Msg:  fmt.Sprintf("[Snowflake] invalid value for option %s: %s", key, value),
			Code: adbc.StatusInvalidArgument,
		}
	}
	switch key {
	case OptionLosslessTimeUnit:
		o.losslessTimeUnit = enabled
	case OptionTimestampTZWithOffset:
		o.timestampTZWithOffset = enabled
	case OptionNativeTemporalEncoding:
		o.nativeTemporalEncoding = enabled
	}
	return nil
}

// get gets OptionLosslessTimeUnit, OptionTimestampTZWithOffset or
// OptionNativeTemporalEncoding.
func (o timeOptions) get(key string) string {
	enabled := o.losslessTimeUnit
	switch key {
	case OptionTimestampTZWithOffset:
		enabled = o.timestampTZWithOffset
	case OptionNativeTemporalEncoding:
		enabled = o.nativeTemporalEncoding
	}
	if enabled {
		return adbc.OptionValueEnabled
	}
	return adbc.OptionValueDisabled
}

// timeUnit returns the Arrow time unit for values with scale fractional
// digits: the unit of scale/3 by default (dropping digits for scales that are
// not a multiple of 3), the finest unit needed for scale with losslessTimeUnit.
func (o timeOptions) timeUnit(scale int64) arrow.TimeUnit {
	if o.losslessTimeUnit {
		return arrow.TimeUnit((scale + 2) / 3)
	}
	return arrow.TimeUnit(scale / 3)
}

// keepsNativeEncoding reports whether columns of the given Snowflake type are
// returned in the encoding Snowflake sends them in: see
// OptionNativeTemporalEncoding.
func (o timeOptions) keepsNativeEncoding(snowflakeType string) bool {
	if !o.nativeTemporalEncoding {
		return false
	}
	switch strings.ToUpper(snowflakeType) {
	case "TIME", "TIMESTAMP_NTZ", "TIMESTAMP_LTZ", "TIMESTAMP_TZ":
		return true
	}
	return false
}

func (o timeOptions) timeType(scale int64) arrow.DataType {
	unit := o.timeUnit(scale)
	if unit <= arrow.Millisecond {
		return &arrow.Time32Type{Unit: unit}
	}
	return &arrow.Time64Type{Unit: unit}
}

func (o timeOptions) timestampUnit(scale int64) arrow.TimeUnit {
	unit := o.timeUnit(scale)
	if unit == arrow.Nanosecond && o.maxTimestampPrecision == Microseconds {
		return arrow.Microsecond
	}
	return unit
}

// timestampTZType returns the Arrow type of TIMESTAMP_TZ values given the
// Arrow type of their UTC timestamp. With OptionTimestampTZWithOffset, it is
// the arrow.timestamp_with_offset canonical extension type
// (https://arrow.apache.org/docs/format/CanonicalExtensions.html#timestamp-with-offset).
func (o timeOptions) timestampTZType(dt *arrow.TimestampType) arrow.DataType {
	if !o.timestampTZWithOffset {
		return dt
	}
	return extensions.NewTimestampWithOffsetType(dt.Unit)
}

// newTimestampWithOffsetArray builds an arrow.timestamp_with_offset array,
// null where valid is false. The fields of its storage are not nullable, so
// they hold zeros under null values.
func newTimestampWithOffsetArray(mem memory.Allocator, dt *extensions.TimestampWithOffsetType, timestamps *array.Timestamp, offsets *array.Int16, valid func(int) bool) arrow.Array {
	storageType := dt.StorageType().(*arrow.StructType)
	n := timestamps.Len()
	tb := array.NewTimestampBuilder(mem, storageType.Field(0).Type.(*arrow.TimestampType))
	defer tb.Release()
	tb.Reserve(n)
	ob := array.NewInt16Builder(mem)
	defer ob.Release()
	ob.Reserve(n)
	validity := memory.NewResizableBuffer(mem)
	defer validity.Release()
	validity.Resize(int(bitutil.BytesForBits(int64(n))))
	nulls := 0
	for i := 0; i < n; i++ {
		if valid(i) {
			bitutil.SetBit(validity.Bytes(), i)
			tb.UnsafeAppend(timestamps.Value(i))
			ob.UnsafeAppend(offsets.Value(i))
		} else {
			bitutil.ClearBit(validity.Bytes(), i)
			nulls++
			tb.UnsafeAppend(0)
			ob.UnsafeAppend(0)
		}
	}
	ts := tb.NewArray()
	defer ts.Release()
	offs := ob.NewArray()
	defer offs.Release()
	buffers := []*memory.Buffer{validity}
	if nulls == 0 {
		buffers = []*memory.Buffer{nil}
	}
	data := array.NewData(dt, n, buffers, []arrow.ArrayData{ts.Data(), offs.Data()}, nulls, 0)
	defer data.Release()
	return array.MakeFromData(data)
}

// normalizeTimestampsWithOffset rebuilds the arrow.timestamp_with_offset
// columns of a record made by a builder, whose null values also set nulls in
// the fields of the storage.
func normalizeTimestampsWithOffset(mem memory.Allocator, rec arrow.RecordBatch) arrow.RecordBatch {
	schema := rec.Schema()
	var cols []arrow.Array
	for i, f := range schema.Fields() {
		dt, ok := f.Type.(*extensions.TimestampWithOffsetType)
		if !ok {
			continue
		}
		if cols == nil {
			cols = append([]arrow.Array{}, rec.Columns()...)
		}
		col := rec.Column(i)
		s := col.(array.ExtensionArray).Storage().(*array.Struct)
		cols[i] = newTimestampWithOffsetArray(mem, dt,
			s.Field(0).(*array.Timestamp), s.Field(1).(*array.Int16), col.IsValid)
		defer cols[i].Release()
	}
	if cols == nil {
		return rec
	}
	defer rec.Release()
	return array.NewRecordBatch(schema, cols, rec.NumRows())
}

var pow10 = [...]int64{1, 10, 100, 1_000, 10_000, 100_000, 1_000_000, 10_000_000, 100_000_000, 1_000_000_000}

// scaledToTime converts an integer count of 10^-scale seconds since the epoch.
func scaledToTime(value, scale int64) time.Time {
	sec, frac := value/pow10[scale], value%pow10[scale]
	if frac < 0 {
		sec--
		frac += pow10[scale]
	}
	return time.Unix(sec, frac*pow10[9-scale])
}

// rescale converts value from 10^-from to 10^-to units, rounding down.
func rescale(value, from, to int64) int64 {
	if to >= from {
		return value * pow10[to-from]
	}
	d := pow10[from-to]
	q := value / d
	if value%d < 0 {
		q--
	}
	return q
}

// convertTimes converts TIME values, an integer count of 10^-scale seconds
// since midnight.
func convertTimes(ctx context.Context, a arrow.Array, dt arrow.DataType, scale int64) (arrow.Array, error) {
	var values []int64
	switch a := a.(type) {
	case *array.Int32:
		values = make([]int64, a.Len())
		for i, v := range a.Int32Values() {
			values[i] = int64(v)
		}
	case *array.Int64:
		values = a.Int64Values()
	default:
		return nil, fmt.Errorf("unexpected Arrow type %s for TIME values", a.DataType())
	}

	bldr := array.NewBuilder(compute.GetAllocator(ctx), dt)
	defer bldr.Release()
	bldr.Reserve(a.Len())
	for i, v := range values {
		if a.IsNull(i) {
			bldr.AppendNull()
			continue
		}
		switch b := bldr.(type) {
		case *array.Time32Builder:
			b.Append(arrow.Time32(rescale(v, scale, 3*int64(b.Type().(*arrow.Time32Type).Unit))))
		case *array.Time64Builder:
			b.Append(arrow.Time64(rescale(v, scale, 3*int64(b.Type().(*arrow.Time64Type).Unit))))
		}
	}
	return bldr.NewArray(), nil
}

// convertTimestamps converts TIMESTAMP_NTZ and TIMESTAMP_LTZ values, either an
// integer count of 10^-scale seconds since the epoch, or a struct of the epoch
// seconds and the nanoseconds.
func convertTimestamps(ctx context.Context, a arrow.Array, dt *arrow.TimestampType, scale int64, maxTimestampPrecision MaxTimestampPrecision) (arrow.Array, error) {
	if a.DataType().ID() == arrow.INT64 && 3*int64(dt.Unit) == scale {
		// the integers are already in the unit
		return compute.CastArray(ctx, a, compute.SafeCastOptions(dt))
	}

	tb := array.NewTimestampBuilder(compute.GetAllocator(ctx), dt)
	defer tb.Release()
	tb.Reserve(a.Len())
	switch a := a.(type) {
	case *array.Struct:
		epoch := a.Field(0).(*array.Int64).Int64Values()
		fraction := a.Field(1).(*array.Int32).Int32Values()
		for i := 0; i < a.Len(); i++ {
			if a.IsNull(i) {
				tb.AppendNull()
				continue
			}
			// the fraction is in nanoseconds, whatever the scale
			v, err := getArrowTimestampFromTime(time.Unix(epoch[i], int64(fraction[i])), dt.Unit, maxTimestampPrecision)
			if err != nil {
				return nil, err
			}
			tb.Append(v)
		}
	case *array.Int64:
		for i, value := range a.Int64Values() {
			if a.IsNull(i) {
				tb.AppendNull()
				continue
			}
			v, err := getArrowTimestampFromTime(scaledToTime(value, scale), dt.Unit, maxTimestampPrecision)
			if err != nil {
				return nil, err
			}
			tb.Append(v)
		}
	default:
		return nil, fmt.Errorf("unexpected Arrow type %s for timestamp values", a.DataType())
	}
	return tb.NewArray(), nil
}

// convertTimestampTZs converts TIMESTAMP_TZ values, a struct of the epoch (an
// integer count of 10^-scale seconds, or epoch seconds and nanoseconds), and
// the time zone offset in minutes plus 1440.
func convertTimestampTZs(ctx context.Context, a arrow.Array, dt *arrow.TimestampType, scale int64, timeOpts timeOptions) (arrow.Array, error) {
	structData, ok := a.(*array.Struct)
	if !ok {
		return nil, fmt.Errorf("unexpected Arrow type %s for TIMESTAMP_TZ values", a.DataType())
	}
	epoch := structData.Field(0).(*array.Int64).Int64Values()
	var fraction []int32
	if structData.NumField() == 3 {
		fraction = structData.Field(1).(*array.Int32).Int32Values()
	}
	tzoffset := structData.Field(structData.NumField() - 1).(*array.Int32).Int32Values()

	pool := compute.GetAllocator(ctx)
	tb := array.NewTimestampBuilder(pool, dt)
	defer tb.Release()
	tb.Reserve(a.Len())
	ob := array.NewInt16Builder(pool)
	defer ob.Release()
	ob.Reserve(a.Len())
	for i := 0; i < a.Len(); i++ {
		if a.IsNull(i) {
			tb.AppendNull()
			ob.AppendNull()
			continue
		}
		var t time.Time
		if fraction != nil {
			// the fraction is in nanoseconds, whatever the scale
			t = time.Unix(epoch[i], int64(fraction[i]))
		} else {
			t = scaledToTime(epoch[i], scale)
		}
		v, err := getArrowTimestampFromTime(t, dt.Unit, timeOpts.maxTimestampPrecision)
		if err != nil {
			return nil, err
		}
		tb.Append(v)
		ob.Append(int16(tzoffset[i] - 1440))
	}

	timestamps := tb.NewArray()
	if !timeOpts.timestampTZWithOffset {
		return timestamps, nil
	}
	defer timestamps.Release()
	offsets := ob.NewArray()
	defer offsets.Release()
	return newTimestampWithOffsetArray(pool, timeOpts.timestampTZType(dt).(*extensions.TimestampWithOffsetType),
		timestamps.(*array.Timestamp), offsets.(*array.Int16), a.IsValid), nil
}

func getArrowTimestampFromTime(val time.Time, unit arrow.TimeUnit, maxTimestampPrecision MaxTimestampPrecision) (arrow.Timestamp, error) {
	if maxTimestampPrecision == NanosecondsNoOverflow && unit == arrow.Nanosecond {
		sec := float64(val.Unix())
		maxSeconds := math.MaxInt64 / 1e9
		minSeconds := math.MinInt64 / 1e9
		if sec > maxSeconds || sec < minSeconds {
			return 0, errToAdbcErr(adbc.StatusInvalidData, fmt.Errorf("timestamp %v overflows when converted to nanoseconds", val))
		}
	}

	return arrow.TimestampFromTime(val, unit)
}

func integerToDecimal128(ctx context.Context, a arrow.Array, dt *arrow.Decimal128Type) (arrow.Array, error) {
	// We can't do a cast directly into the destination type because the numbers we get from Snowflake
	// are scaled integers. So not only would the cast produce the wrong value, it also risks producing
	// an error of precisions which e.g. can't hold every int64. To work around these problems, we instead
	// cast into a decimal type of a precision and scale which we know will hold all values and won't
	// require scaling, We then substitute the type on this array with the actual return type.

	dt0 := &arrow.Decimal128Type{
		Precision: int32(20),
		Scale:     int32(0),
	}
	result, err := compute.CastArray(ctx, a, compute.SafeCastOptions(dt0))
	if err != nil {
		return nil, err
	}

	data := result.Data()
	result.Data().Reset(dt, data.Len(), data.Buffers(), data.Children(), data.NullN(), data.Offset())
	return result, err
}

func rowTypesToArrowSchema(_ context.Context, ld gosnowflake.ArrowStreamLoader, useHighPrecision bool, timeOpts timeOptions) (*arrow.Schema, error) {
	var loc *time.Location

	metadata := ld.RowTypes()
	fields := make([]arrow.Field, len(metadata))
	for i, srcMeta := range metadata {
		fields[i] = arrow.Field{
			Name:     srcMeta.Name,
			Nullable: srcMeta.Nullable,
			Metadata: arrow.MetadataFrom(map[string]string{
				MetadataKeySnowflakeType: srcMeta.Type,
			}),
		}
		switch srcMeta.Type {
		case "fixed":
			if useHighPrecision {
				fields[i].Type = &arrow.Decimal128Type{
					Precision: int32(srcMeta.Precision),
					Scale:     int32(srcMeta.Scale),
				}
			} else {
				// Check scale to determine if this is an integer or decimal
				if srcMeta.Scale == 0 {
					fields[i].Type = arrow.PrimitiveTypes.Int64
				} else {
					fields[i].Type = arrow.PrimitiveTypes.Float64
				}
			}
		case "boolean":
			fields[i].Type = arrow.FixedWidthTypes.Boolean
		case "real":
			fields[i].Type = arrow.PrimitiveTypes.Float64
		case "date":
			fields[i].Type = arrow.PrimitiveTypes.Date32
		case "time":
			fields[i].Type = arrow.FixedWidthTypes.Time64ns
		case "timestamp_ntz":
			fields[i].Type = &arrow.TimestampType{Unit: timeOpts.timestampUnit(srcMeta.Scale)}
		case "timestamp_tz":
			fields[i].Type = timeOpts.timestampTZType(&arrow.TimestampType{TimeZone: "UTC", Unit: timeOpts.timestampUnit(srcMeta.Scale)})
		case "timestamp_ltz":
			if loc == nil {
				loc = ld.Location()
			}
			if timeOpts.maxTimestampPrecision == Microseconds {
				fields[i].Type = &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: loc.String()}
			} else {
				fields[i].Type = &arrow.TimestampType{Unit: arrow.Nanosecond, TimeZone: "UTC"}
			}
		case "binary":
			fields[i].Type = arrow.BinaryTypes.Binary
		default:
			fields[i].Type = arrow.BinaryTypes.String
		}
	}
	// Add query ID and DML counts to schema metadata
	meta := map[string]string{
		MetadataKeySnowflakeQueryID: ld.QueryID(),
	}
	addStatsMetadata(meta, ld)
	schemaMetadata := arrow.MetadataFrom(meta)
	return arrow.NewSchema(fields, &schemaMetadata), nil
}

func extractTimestamp(src *string) (sec, nsec int64, err error) {
	s, ms, hasFraction := strings.Cut(*src, ".")
	sec, err = strconv.ParseInt(s, 10, 64)
	if err != nil {
		return
	}

	if !hasFraction {
		return
	}

	nsec, err = strconv.ParseInt(ms+strings.Repeat("0", 9-len(ms)), 10, 64)
	return
}

// parseJSONTimestamp parses a TIMESTAMP_* value of a JSON result: the epoch
// seconds with an optional fraction, followed for TIMESTAMP_TZ by a space and
// the time zone offset in minutes plus 1440. The offset is returned in minutes.
func parseJSONTimestamp(field arrow.Field, src string) (t time.Time, offset int64, err error) {
	snowflakeType, ok := field.Metadata.GetValue(MetadataKeySnowflakeType)
	if !ok {
		return t, 0, errToAdbcErr(
			adbc.StatusInvalidData,
			fmt.Errorf("key %s not found in metadata for field %s", MetadataKeySnowflakeType, field.Name),
		)
	}

	if snowflakeType == "timestamp_tz" {
		tm := strings.Split(src, " ")
		if len(tm) != 2 {
			return t, 0, adbc.Error{
				Msg:        "invalid TIMESTAMP_TZ data. value doesn't consist of two numeric values separated by a space: " + src,
				SqlState:   [5]byte{'2', '2', '0', '0', '7'},
				VendorCode: 268000,
				Code:       adbc.StatusInvalidData,
			}
		}
		src = tm[0]
		offset, err = strconv.ParseInt(tm[1], 10, 64)
		if err != nil {
			return t, 0, adbc.Error{
				Msg:        "invalid TIMESTAMP_TZ data. offset value is not an integer: " + tm[1],
				SqlState:   [5]byte{'2', '2', '0', '0', '7'},
				VendorCode: 268000,
				Code:       adbc.StatusInvalidData,
			}
		}
		offset -= 1440
	}

	sec, nsec, err := extractTimestamp(&src)
	if err != nil {
		return t, 0, err
	}
	return time.Unix(sec, nsec), offset, nil
}

func jsonDataToArrow(_ context.Context, bldr *array.RecordBuilder, rawData [][]*string, timeOpts timeOptions) (arrow.RecordBatch, error) {
	fieldBuilders := bldr.Fields()
	for _, rec := range rawData {
		for i, col := range rec {
			field := fieldBuilders[i]

			if col == nil {
				field.AppendNull()
				continue
			}

			switch fb := field.(type) {
			case *array.Time64Builder:
				sec, nsec, err := extractTimestamp(col)
				if err != nil {
					return nil, err
				}

				fb.Append(arrow.Time64(sec*1e9 + nsec))
			case *array.TimestampBuilder:
				t, _, err := parseJSONTimestamp(bldr.Schema().Field(i), *col)
				if err != nil {
					return nil, err
				}
				ts, err := getArrowTimestampFromTime(t, fb.Type().(*arrow.TimestampType).Unit, timeOpts.maxTimestampPrecision)
				if err != nil {
					return nil, err
				}
				fb.Append(ts)
			case *extensions.TimestampWithOffsetBuilder:
				// TIMESTAMP_TZ with OptionTimestampTZWithOffset. The offset is
				// Snowflake's, not the one of a time.Time, so build the storage.
				t, offset, err := parseJSONTimestamp(bldr.Schema().Field(i), *col)
				if err != nil {
					return nil, err
				}
				sb := fb.StorageBuilder().(*array.StructBuilder)
				tsb := sb.FieldBuilder(0).(*array.TimestampBuilder)
				ts, err := getArrowTimestampFromTime(t, tsb.Type().(*arrow.TimestampType).Unit, timeOpts.maxTimestampPrecision)
				if err != nil {
					return nil, err
				}
				sb.Append(true)
				tsb.Append(ts)
				sb.FieldBuilder(1).(*array.Int16Builder).Append(int16(offset))
			case *array.BinaryBuilder:
				b, err := hex.DecodeString(*col)
				if err != nil {
					return nil, adbc.Error{
						Msg:        err.Error(),
						VendorCode: 268002,
						SqlState:   [5]byte{'2', '2', '0', '0', '3'},
						Code:       adbc.StatusInvalidData,
					}
				}
				fb.Append(b)
			default:
				if err := fb.AppendValueFromString(*col); err != nil {
					return nil, err
				}
			}
		}
	}
	return normalizeTimestampsWithOffset(memory.DefaultAllocator, bldr.NewRecordBatch()), nil
}

type reader struct {
	refCount   int64
	schema     *arrow.Schema
	chs        []chan arrow.RecordBatch
	curChIndex int
	// A stream holds its slot until Next observes its closed, drained channel.
	streamSlots *semaphore.Weighted
	rec         arrow.RecordBatch
	err         error

	cancelFn context.CancelFunc
	done     chan struct{} // signals all producer goroutines have finished
}

const defaultStreamMaxRetries = 3

// batchStreamer is the subset of gosnowflake.ArrowStreamBatch needed for reading.
type batchStreamer interface {
	GetStream(ctx context.Context) (io.ReadCloser, error)
}

// countingReadCloser wraps an io.ReadCloser and counts bytes read.
// Used for diagnosing truncated Arrow IPC streams.
type countingReadCloser struct {
	inner     io.ReadCloser
	bytesRead int64
}

func (c *countingReadCloser) Read(p []byte) (int, error) {
	n, err := c.inner.Read(p)
	c.bytesRead += int64(n)
	return n, err
}

func (c *countingReadCloser) Close() error {
	return c.inner.Close()
}

// readBatchRecords reads all Arrow records from a Snowflake batch with retries.
// It does not buffer the raw byte stream; instead it reads Arrow IPC messages
// directly from the network and accumulates transformed record batches in memory.
// If a stream fails mid-read, all partial records are released and the entire
// batch is re-downloaded. Records are only returned on full success, preventing
// partial results from entering channels.
func readBatchRecords(ctx context.Context, batch batchStreamer, alloc memory.Allocator, transform recordTransformer, maxRetries int) ([]arrow.RecordBatch, error) {
	var lastErr error
	for attempt := 0; attempt <= maxRetries; attempt++ {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}

		recs, err := tryReadBatch(ctx, batch, alloc, transform)
		if err == nil {
			trace.SpanFromContext(ctx).AddEvent("readBatchRecords.success", trace.WithAttributes(
				attribute.Int("attempt", attempt),
				attribute.Int("records", len(recs)),
			))
			return recs, nil
		}
		trace.SpanFromContext(ctx).AddEvent("readBatchRecords.failed", trace.WithAttributes(
			attribute.Int("attempt", attempt),
			attribute.String("error", err.Error()),
		))
		// Release any partial records from the failed attempt
		for _, r := range recs {
			r.Release()
		}
		lastErr = err
	}
	return nil, fmt.Errorf("failed to read Arrow batch after %d attempts: %w", maxRetries+1, lastErr)
}

func tryReadBatch(ctx context.Context, batch batchStreamer, alloc memory.Allocator, transform recordTransformer) (recs []arrow.RecordBatch, err error) {
	raw, err := batch.GetStream(ctx)
	if err != nil {
		return nil, err
	}
	stream := &countingReadCloser{inner: raw}
	defer func() {
		err = errors.Join(err, stream.Close())
	}()

	rr, err := ipc.NewReader(stream, ipc.WithAllocator(alloc))
	if err != nil {
		return nil, fmt.Errorf("ipc.NewReader failed after reading %d bytes: %w", stream.bytesRead, err)
	}
	defer rr.Release()

	for rr.Next() && ctx.Err() == nil {
		rec := rr.RecordBatch()
		rec, err = transform(ctx, rec)
		if err != nil {
			return recs, err
		}
		recs = append(recs, rec)
	}
	if err = rr.Err(); err != nil {
		return recs, err
	}
	if ctx.Err() != nil {
		return recs, ctx.Err()
	}
	return recs, nil
}

// readJSONBatches handles the case where GetBatches() returned downloadable
// chunks that contain JSON data instead of Arrow IPC. This happens with some
// Snowflake stored procedures that return JSON-format results even when Arrow
// was requested, and where the inline JSONData() is empty because all data
// arrives via downloadable chunks.
//
// batch0Data contains the already-read bytes for batches[0] (since its stream
// was consumed during format detection). Remaining batches are read via GetStream.
func readJSONBatches(ctx context.Context, alloc memory.Allocator, ld gosnowflake.ArrowStreamLoader, batches []gosnowflake.ArrowStreamBatch, batch0Data []byte, timeOpts timeOptions, useHighPrecision bool) (array.RecordReader, error) {
	trace.SpanFromContext(ctx).AddEvent("readJSONBatches", trace.WithAttributes(
		attribute.Int("batches", len(batches)),
	))

	schema, err := rowTypesToArrowSchema(ctx, ld, useHighPrecision, timeOpts)
	if err != nil {
		return nil, adbc.Error{
			Msg:  err.Error(),
			Code: adbc.StatusInternal,
		}
	}

	if ld.TotalRows() == 0 {
		return array.NewRecordReader(schema, []arrow.RecordBatch{})
	}

	bldr := array.NewRecordBuilder(alloc, schema)
	defer bldr.Release()

	var results []arrow.RecordBatch
	var rawData [][]*string
	for batchIdx, b := range batches {
		var data []byte
		if batchIdx == 0 {
			// Use the already-read data for batch[0]
			data = batch0Data
		} else {
			rdr, err := b.GetStream(ctx)
			if err != nil {
				return nil, adbc.Error{
					Msg:  fmt.Sprintf("batch[%d]: GetStream failed: %s", batchIdx, err.Error()),
					Code: adbc.StatusInternal,
				}
			}

			data, err = io.ReadAll(rdr)
			rdrErr := rdr.Close()
			if err != nil {
				return nil, adbc.Error{
					Msg:  fmt.Sprintf("batch[%d]: ReadAll failed: %s", batchIdx, err.Error()),
					Code: adbc.StatusInternal,
				}
			} else if rdrErr != nil {
				return nil, rdrErr
			}
		}

		trace.SpanFromContext(ctx).AddEvent("readJSONBatches.batch", trace.WithAttributes(
			attribute.Int("batchIndex", batchIdx),
			attribute.Int("bytes", len(data)),
			attribute.Int64("numRows", b.NumRows()),
		))

		if cap(rawData) >= int(b.NumRows()) {
			rawData = rawData[:b.NumRows()]
		} else {
			rawData = make([][]*string, b.NumRows())
		}
		bldr.Reserve(int(b.NumRows()))

		offset, buf := int64(0), bytes.NewReader(data)
		for i := 0; i < int(b.NumRows()); i++ {
			dec := json.NewDecoder(buf)
			if err = dec.Decode(&rawData[i]); err != nil {
				return nil, adbc.Error{
					Msg:  fmt.Sprintf("batch[%d] row[%d]: JSON decode failed: %s", batchIdx, i, err.Error()),
					Code: adbc.StatusInternal,
				}
			}

			offset += dec.InputOffset() + 1
			if _, err = buf.Seek(offset, 0); err != nil {
				return nil, adbc.Error{
					Msg:  fmt.Sprintf("batch[%d] row[%d]: seek failed: %s", batchIdx, i, err.Error()),
					Code: adbc.StatusInternal,
				}
			}
		}

		rec, err := jsonDataToArrow(ctx, bldr, rawData, timeOpts)
		if err != nil {
			return nil, err
		}
		defer rec.Release()

		results = append(results, rec)
	}

	return array.NewRecordReader(schema, results)
}

func newRecordReader(ctx context.Context, alloc memory.Allocator, ld gosnowflake.ArrowStreamLoader, bufferSize, prefetchConcurrency int, useHighPrecision, streamRetryEnabled, boundedPrefetch bool, timeOpts timeOptions) (array.RecordReader, error) {
	batches, err := ld.GetBatches()
	if err != nil {
		return nil, errToAdbcErr(adbc.StatusInternal, err)
	}

	// if the first chunk was JSON, that means this was a metadata query which
	// is only returning JSON data rather than Arrow
	rawData := ld.JSONData()
	if len(rawData) > 0 {
		// construct an Arrow schema based on reading the JSON metadata description of the
		// result type schema
		schema, err := rowTypesToArrowSchema(ctx, ld, useHighPrecision, timeOpts)
		if err != nil {
			return nil, adbc.Error{
				Msg:  err.Error(),
				Code: adbc.StatusInternal,
			}
		}

		if ld.TotalRows() == 0 {
			return array.NewRecordReader(schema, []arrow.RecordBatch{})
		}

		bldr := array.NewRecordBuilder(alloc, schema)
		defer bldr.Release()

		rec, err := jsonDataToArrow(ctx, bldr, rawData, timeOpts)
		if err != nil {
			return nil, err
		}
		defer rec.Release()

		results := []arrow.RecordBatch{rec}
		for _, b := range batches {
			rdr, err := b.GetStream(ctx)
			if err != nil {
				return nil, adbc.Error{
					Msg:  err.Error(),
					Code: adbc.StatusInternal,
				}
			}

			// the "JSON" data returned isn't valid JSON. Instead it is a list of
			// comma-delimited JSON lists containing every value as a string, except
			// for a JSON null to represent nulls. Thus we can't just use the existing
			// JSON parsing code in Arrow.
			data, err := io.ReadAll(rdr)
			rdrErr := rdr.Close()
			if err != nil {
				return nil, adbc.Error{
					Msg:  err.Error(),
					Code: adbc.StatusInternal,
				}
			} else if rdrErr != nil {
				return nil, rdrErr
			}

			if cap(rawData) >= int(b.NumRows()) {
				rawData = rawData[:b.NumRows()]
			} else {
				rawData = make([][]*string, b.NumRows())
			}
			bldr.Reserve(int(b.NumRows()))

			// we grab the entire JSON message and create a bytes reader
			offset, buf := int64(0), bytes.NewReader(data)
			for i := 0; i < int(b.NumRows()); i++ {
				// we construct a decoder from the bytes.Reader to read the next JSON list
				// of columns (one row) from the input
				dec := json.NewDecoder(buf)
				if err = dec.Decode(&rawData[i]); err != nil {
					return nil, adbc.Error{
						Msg:  err.Error(),
						Code: adbc.StatusInternal,
					}
				}

				// dec.InputOffset() now represents the index of the ',' so we skip the comma
				offset += dec.InputOffset() + 1
				// then seek the buffer to that spot. we have to seek based on the start
				// because json.Decoder can read from the buffer more than is necessary to
				// process the JSON data.
				if _, err = buf.Seek(offset, 0); err != nil {
					return nil, adbc.Error{
						Msg:  err.Error(),
						Code: adbc.StatusInternal,
					}
				}
			}

			// now that we have our [][]*string of JSON data, we can pass it to get converted
			// to an Arrow record batch and appended to our slice of batches
			rec, err := jsonDataToArrow(ctx, bldr, rawData, timeOpts)
			if err != nil {
				return nil, err
			}
			defer rec.Release()

			results = append(results, rec)
		}

		return array.NewRecordReader(schema, results)
	}

	// Handle empty batches case early
	if len(batches) == 0 {
		schema, err := rowTypesToArrowSchema(ctx, ld, useHighPrecision, timeOpts)
		if err != nil {
			return nil, err
		}
		_, cancelFn := context.WithCancel(ctx)
		rdr := &reader{
			refCount: 1,
			chs:      nil,
			err:      nil,
			cancelFn: cancelFn,
			done:     make(chan struct{}),
		}
		close(rdr.done) // No goroutines to wait for
		// The schema of results without rows is converted even with
		// OptionNativeTemporalEncoding: their encoding is not known.
		schemaOpts := timeOpts
		schemaOpts.nativeTemporalEncoding = false
		rdr.schema, _ = getTransformer(schema, ld, useHighPrecision, schemaOpts)
		return rdr, nil
	}

	trace.SpanFromContext(ctx).AddEvent("newRecordReader", trace.WithAttributes(
		attribute.Int("batches", len(batches)),
		attribute.Int64("totalRows", ld.TotalRows()),
		attribute.Int("jsonDataLen", len(ld.JSONData())),
	))

	raw0, err := batches[0].GetStream(ctx)
	if err != nil {
		return nil, errToAdbcErr(adbc.StatusIO, err)
	}

	// Use the QueryResultFormatProvider interface to detect when the server
	// returned JSON-formatted chunks instead of Arrow IPC. Some statements
	// such as `CALL stored_procedure() RETURNS TABLE(...)` always come back
	// as JSON regardless of the Arrow request.
	if fp, ok := ld.(gosnowflake.QueryResultFormatProvider); ok && fp.QueryResultFormat() == "json" {
		raw0Data, err := io.ReadAll(raw0)
		_ = raw0.Close()
		if err != nil {
			return nil, errToAdbcErr(adbc.StatusIO, fmt.Errorf("batch[0]: ReadAll failed: %w", err))
		}
		trace.SpanFromContext(ctx).AddEvent("newRecordReader.jsonFormat", trace.WithAttributes(
			attribute.Int("batch0Bytes", len(raw0Data)),
		))
		return readJSONBatches(ctx, alloc, ld, batches, raw0Data, timeOpts, useHighPrecision)
	}

	r := &countingReadCloser{inner: raw0}

	rr, err := ipc.NewReader(r, ipc.WithAllocator(alloc))
	if err != nil {
		trace.SpanFromContext(ctx).AddEvent("newRecordReader.ipcReaderFailed", trace.WithAttributes(
			attribute.Int64("bytesRead", r.bytesRead),
			attribute.String("error", err.Error()),
		))
		_ = r.Close()
		return nil, adbc.Error{
			Msg:  fmt.Sprintf("batch[0]: ipc.NewReader failed after reading %d bytes: %s", r.bytesRead, err.Error()),
			Code: adbc.StatusInvalidState,
		}
	}
	trace.SpanFromContext(ctx).AddEvent("newRecordReader.schemaOK", trace.WithAttributes(
		attribute.Int64("bytesRead", r.bytesRead),
		attribute.String("schema", rr.Schema().String()),
	))

	// Now setup concurrency primitives after error-prone operations
	group, ctx := errgroup.WithContext(compute.WithAllocator(ctx, alloc))
	ctx, cancelFn := context.WithCancel(ctx)
	group.SetLimit(prefetchConcurrency)

	var streamSlots *semaphore.Weighted
	if boundedPrefetch {
		streamSlots = semaphore.NewWeighted(int64(prefetchConcurrency))
		// The first stream is already open for schema detection and also
		// counts toward the limit, even if all of its records fit in its channel.
		if err := streamSlots.Acquire(ctx, 1); err != nil {
			cancelFn()
			rr.Release()
			_ = r.Close()
			return nil, err
		}
	}

	// Allocate every batch's channel synchronously, before any producer
	// goroutine starts. Next()/Release() index into chs[i] as soon as the
	// caller gets rdr back; if chs[i] were created lazily inside a spawned
	// goroutine instead, a fast caller could observe chs[i] as nil (its
	// zero value) and block on it forever -- receiving from a nil channel
	// never completes, so a later goroutine finally assigning a real
	// channel into that slot doesn't unblock it.
	// Port of https://github.com/adbc-drivers/snowflake/commit/269357fcd25fbcf0ebf156a1ad10ec36a7bd735c
	chs := make([]chan arrow.RecordBatch, len(batches))
	for i := range chs {
		chs[i] = make(chan arrow.RecordBatch, bufferSize)
	}

	rdr := &reader{
		refCount:    1,
		chs:         chs,
		streamSlots: streamSlots,
		err:         nil,
		cancelFn:    cancelFn,
		done:        make(chan struct{}),
	}

	var recTransform recordTransformer
	rdr.schema, recTransform = getTransformer(rr.Schema(), ld, useHighPrecision, timeOpts)

	group.Go(func() (err error) {
		defer rr.Release()
		defer func() {
			err = errors.Join(err, r.Close())
		}()
		if len(batches) > 1 {
			defer close(chs[0])
		}

		for rr.Next() && ctx.Err() == nil {
			rec := rr.RecordBatch()
			rec, err = recTransform(ctx, rec)
			if err != nil {
				return err
			}

			// Use context-aware send to prevent deadlock
			select {
			case chs[0] <- rec:
				// Successfully sent
			case <-ctx.Done():
				// Context cancelled, clean up and exit
				rec.Release()
				return ctx.Err()
			}
		}
		return rr.Err()
	})

	lastChannelIndex := len(chs) - 1
	go func() {
		var acquireErr error
		for i := range batches[1:] {
			batch, batchIdx := &batches[i+1], i+1
			if streamSlots != nil {
				if err := streamSlots.Acquire(ctx, 1); err != nil {
					acquireErr = err
					for _, ch := range chs[batchIdx:lastChannelIndex] {
						close(ch)
					}
					break
				}
			}
			group.Go(func(batch batchStreamer, batchIdx int) func() error {
				return func() (err error) {
					// close channels (except the last) so that Next can move on to the next channel properly
					if batchIdx != lastChannelIndex {
						defer close(chs[batchIdx])
					}

					if streamRetryEnabled {
						recs, err := readBatchRecords(ctx, batch, alloc, recTransform, defaultStreamMaxRetries)
						if err != nil {
							trace.SpanFromContext(ctx).AddEvent("batch.readBatchRecords.failed", trace.WithAttributes(
								attribute.Int("batchIndex", batchIdx),
								attribute.String("error", err.Error()),
							))
							return err
						}
						trace.SpanFromContext(ctx).AddEvent("batch.readBatchRecords.success", trace.WithAttributes(
							attribute.Int("batchIndex", batchIdx),
							attribute.Int("records", len(recs)),
						))
						for i, rec := range recs {
							select {
							case chs[batchIdx] <- rec:
								recs[i] = nil // ownership transferred to channel
							case <-ctx.Done():
								rec.Release()
								// Release only unsent records
								for _, r := range recs[i+1:] {
									if r != nil {
										r.Release()
									}
								}
								return ctx.Err()
							}
						}
						return nil
					}

					// Original streaming path: read directly from stream without buffering
					rawStream, err := batch.GetStream(ctx)
					if err != nil {
						trace.SpanFromContext(ctx).AddEvent("batch.GetStream.failed", trace.WithAttributes(
							attribute.Int("batchIndex", batchIdx),
							attribute.String("error", err.Error()),
						))
						return err
					}
					countingStream := &countingReadCloser{inner: rawStream}
					defer func() {
						err = errors.Join(err, countingStream.Close())
					}()

					rr, err := ipc.NewReader(countingStream, ipc.WithAllocator(alloc))
					if err != nil {
						trace.SpanFromContext(ctx).AddEvent("batch.ipcReader.failed", trace.WithAttributes(
							attribute.Int("batchIndex", batchIdx),
							attribute.Int64("bytesRead", countingStream.bytesRead),
							attribute.String("error", err.Error()),
						))
						return fmt.Errorf("batch[%d]: ipc.NewReader failed after reading %d bytes: %w", batchIdx, countingStream.bytesRead, err)
					}
					defer rr.Release()

					for rr.Next() && ctx.Err() == nil {
						rec := rr.RecordBatch()
						rec, err = recTransform(ctx, rec)
						if err != nil {
							return err
						}
						select {
						case chs[batchIdx] <- rec:
						case <-ctx.Done():
							rec.Release()
							return ctx.Err()
						}
					}
					return rr.Err()
				}
			}(batch, batchIdx))
		}

		// place this here so that we always clean up, but they can't be in a
		// separate goroutine. Otherwise we'll have a race condition between
		// the call to wait and the calls to group.Go to kick off the jobs
		// to perform the pre-fetching (GH-1283).
		rdr.err = errors.Join(acquireErr, group.Wait())
		// don't close the last channel until after the group is finished,
		// so that Next() can only return after reader.err may have been set
		close(chs[lastChannelIndex])
		// Signal that all producer goroutines have finished
		close(rdr.done)
	}()

	return rdr, nil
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
		if r.streamSlots != nil {
			r.streamSlots.Release(1)
		}
		r.curChIndex++
	}
	return r.rec != nil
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

		// Wait for all producer goroutines to finish before draining channels
		// This prevents deadlock where producers are blocked on sends
		<-r.done

		// Now safely drain remaining data from channels
		// All channels should be closed at this point
		for _, ch := range r.chs {
			if ch == nil {
				continue
			}
			for rec := range ch {
				rec.Release()
			}
		}
	}
}

var _ array.RecordReader = (*reader)(nil)
