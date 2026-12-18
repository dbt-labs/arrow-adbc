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

package snowflake_test

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/apache/arrow-adbc/go/adbc"
	driver "github.com/apache/arrow-adbc/go/adbc/driver/snowflake"
	"github.com/apache/arrow-adbc/go/adbc/validation"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
)

// Values of every TIME and TIMESTAMP_* scale, before and after the epoch.
var temporalTestValues = []time.Time{
	time.Date(2024, 1, 2, 3, 4, 5, 123456789, time.UTC),
	time.Date(1969, 12, 31, 23, 59, 59, 987654321, time.UTC),
}

// temporalQuery selects, for each value, TIME, TIMESTAMP_NTZ, TIMESTAMP_LTZ and
// TIMESTAMP_TZ (with a +05:30 offset) columns of the given scale, with the value
// truncated to the scale. Rows are ordered like temporalTestValues.
func temporalQuery(scale int) string {
	var rows []string
	for i, v := range temporalTestValues {
		v = v.Truncate(time.Duration(pow10(9 - scale)))
		layout := "2006-01-02 15:04:05"
		if scale > 0 {
			layout += "." + strings.Repeat("0", scale)
		}
		ts := v.Format(layout)
		tz := v.In(time.FixedZone("", 5*3600+1800)).Format(layout)
		rows = append(rows, fmt.Sprintf(
			"SELECT %d AS i, '%s'::TIME(%d) AS t, '%s'::TIMESTAMP_NTZ(%d) AS ntz, '%s +00:00'::TIMESTAMP_LTZ(%d) AS ltz, '%s +05:30'::TIMESTAMP_TZ(%d) AS tz",
			i, ts[11:], scale, ts, scale, ts, scale, tz, scale))
	}
	return strings.Join(rows, " UNION ALL ") + " ORDER BY i"
}

func pow10(n int) int64 {
	v := int64(1)
	for ; n > 0; n-- {
		v *= 10
	}
	return v
}

// queryTemporal runs temporalQuery(scale) with the given statement options.
func (suite *SnowflakeTests) queryTemporal(scale int, opts map[string]string) arrow.RecordBatch {
	stmt, err := suite.cnxn.NewStatement()
	suite.Require().NoError(err)
	defer validation.CheckedClose(suite.T(), stmt)
	for k, v := range opts {
		suite.Require().NoError(stmt.SetOption(k, v))
	}
	suite.Require().NoError(stmt.SetSqlQuery(temporalQuery(scale)))
	rdr, _, err := stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err, "scale %d", scale)
	defer rdr.Release()
	suite.Require().True(rdr.Next(), "scale %d: %v", scale, rdr.Err())
	rec := rdr.RecordBatch()
	rec.Retain()
	suite.Require().False(rdr.Next())
	return rec
}

func (suite *SnowflakeTests) checkTemporal(rec arrow.RecordBatch, scale int, digits int, withOffset bool) {
	msg := fmt.Sprintf("scale %d", scale)
	suite.Require().EqualValues(len(temporalTestValues), rec.NumRows(), msg)
	for row, v := range temporalTestValues {
		want := v.Truncate(time.Duration(pow10(9 - scale))).Truncate(time.Duration(pow10(9 - digits)))
		midnight := time.Date(want.Year(), want.Month(), want.Day(), 0, 0, 0, 0, time.UTC)

		var gotTime time.Duration
		switch t := rec.Column(1).(type) {
		case *array.Time32:
			gotTime = t.Value(row).ToTime(t.DataType().(*arrow.Time32Type).Unit).Sub(time.Unix(0, 0).UTC())
		case *array.Time64:
			gotTime = t.Value(row).ToTime(t.DataType().(*arrow.Time64Type).Unit).Sub(time.Unix(0, 0).UTC())
		}
		// TIME is not capped by the maximum timestamp precision
		wantTime := v.Truncate(time.Duration(pow10(9 - scale))).Sub(midnight)
		suite.Equal(wantTime.Truncate(time.Duration(pow10(9-3*(int(unitOf(rec.Column(1).DataType())))))), gotTime, "%s: TIME row %d", msg, row)

		for col := 2; col <= 3; col++ {
			ts := rec.Column(col).(*array.Timestamp)
			unit := ts.DataType().(*arrow.TimestampType).Unit
			suite.Equal(want, ts.Value(row).ToTime(unit), "%s: %s row %d", msg, rec.ColumnName(col), row)
		}

		tz := rec.Column(4)
		if withOffset {
			s := tz.(*extensions.TimestampWithOffsetArray).Storage().(*array.Struct)
			ts := s.Field(0).(*array.Timestamp)
			suite.Equal(want, ts.Value(row).ToTime(ts.DataType().(*arrow.TimestampType).Unit), "%s: TZ row %d", msg, row)
			suite.EqualValues(330, s.Field(1).(*array.Int16).Value(row), "%s: TZ offset row %d", msg, row)
		} else {
			ts := tz.(*array.Timestamp)
			suite.Equal(want, ts.Value(row).ToTime(ts.DataType().(*arrow.TimestampType).Unit), "%s: TZ row %d", msg, row)
		}
	}
}

func unitOf(dt arrow.DataType) arrow.TimeUnit {
	switch dt := dt.(type) {
	case *arrow.Time32Type:
		return dt.Unit
	case *arrow.Time64Type:
		return dt.Unit
	case *arrow.TimestampType:
		return dt.Unit
	}
	panic(dt)
}

// The default units drop the digits beyond scale / 3 * 3, but the values are
// otherwise exact.
func (suite *SnowflakeTests) TestTemporalScales() {
	for scale := 0; scale <= 9; scale++ {
		rec := suite.queryTemporal(scale, nil)
		suite.checkTemporal(rec, scale, scale/3*3, false)
		for col := 1; col <= 4; col++ {
			suite.Equal(arrow.TimeUnit(scale/3), unitOf(rec.Column(col).DataType()), "scale %d: %s", scale, rec.ColumnName(col))
		}
		rec.Release()
	}
}

func (suite *SnowflakeTests) TestTemporalLosslessTimeUnit() {
	opts := map[string]string{driver.OptionLosslessTimeUnit: adbc.OptionValueEnabled}
	for scale := 0; scale <= 9; scale++ {
		rec := suite.queryTemporal(scale, opts)
		suite.checkTemporal(rec, scale, scale, false)
		for col := 1; col <= 4; col++ {
			suite.Equal(arrow.TimeUnit((scale+2)/3), unitOf(rec.Column(col).DataType()), "scale %d: %s", scale, rec.ColumnName(col))
		}
		rec.Release()
	}
}

func (suite *SnowflakeTests) TestTemporalTimestampTZWithOffset() {
	opts := map[string]string{
		driver.OptionLosslessTimeUnit:      adbc.OptionValueEnabled,
		driver.OptionTimestampTZWithOffset: adbc.OptionValueEnabled,
	}
	for scale := 0; scale <= 9; scale++ {
		rec := suite.queryTemporal(scale, opts)
		suite.checkTemporal(rec, scale, scale, true)
		rec.Release()
	}

	// empty results have the same schema
	stmt, err := suite.cnxn.NewStatement()
	suite.Require().NoError(err)
	defer validation.CheckedClose(suite.T(), stmt)
	for k, v := range opts {
		suite.Require().NoError(stmt.SetOption(k, v))
	}
	suite.Require().NoError(stmt.SetSqlQuery("SELECT '2024-01-02 03:04:05 +05:30'::TIMESTAMP_TZ(4) AS tz WHERE FALSE"))
	rdr, _, err := stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()
	// the arrow.timestamp_with_offset canonical extension type
	suite.Equal(extensions.NewTimestampWithOffsetType(arrow.Microsecond), rdr.Schema().Field(0).Type)
}

// nativeTemporal reads a value of a column returned with
// OptionNativeTemporalEncoding: the time since the epoch (since midnight for
// TIME) and, for TIMESTAMP_TZ, the time zone offset in minutes.
func nativeTemporal(field arrow.Field, col arrow.Array, row int) (time.Time, int64, error) {
	s, ok := field.Metadata.GetValue("scale")
	if !ok {
		return time.Time{}, 0, fmt.Errorf("no scale in the metadata of %s", field.Name)
	}
	scale, err := strconv.Atoi(s)
	if err != nil {
		return time.Time{}, 0, err
	}
	ticks := func(v int64) time.Time {
		unit := pow10(scale)
		sec, frac := v/unit, v%unit
		if frac < 0 {
			sec, frac = sec-1, frac+unit
		}
		return time.Unix(sec, frac*pow10(9-scale)).UTC()
	}
	integer := func(a arrow.Array) (int64, error) {
		switch a := a.(type) {
		case *array.Int64:
			return a.Value(row), nil
		case *array.Int32:
			return int64(a.Value(row)), nil
		}
		return 0, fmt.Errorf("unexpected %s in %s", a.DataType(), field.Name)
	}

	s2, ok := col.(*array.Struct)
	if !ok {
		v, err := integer(col)
		return ticks(v), 0, err
	}
	var epoch, fraction, timezone arrow.Array
	st := s2.DataType().(*arrow.StructType)
	for i, f := range st.Fields() {
		switch f.Name {
		case "epoch":
			epoch = s2.Field(i)
		case "fraction":
			fraction = s2.Field(i)
		case "timezone":
			timezone = s2.Field(i)
		}
	}
	if epoch == nil {
		return time.Time{}, 0, fmt.Errorf("no epoch in %s", field.Name)
	}
	e, err := integer(epoch)
	if err != nil {
		return time.Time{}, 0, err
	}
	t := ticks(e)
	if fraction != nil {
		f, err := integer(fraction)
		if err != nil {
			return time.Time{}, 0, err
		}
		t = time.Unix(e, f).UTC()
	}
	var offset int64
	if timezone != nil {
		tz, err := integer(timezone)
		if err != nil {
			return time.Time{}, 0, err
		}
		offset = tz - 1440
	}
	return t, offset, nil
}

// The values are exact at every scale, whatever OptionLosslessTimeUnit and
// OptionTimestampTZWithOffset are.
func (suite *SnowflakeTests) TestTemporalNativeEncoding() {
	for _, opts := range []map[string]string{
		{driver.OptionNativeTemporalEncoding: adbc.OptionValueEnabled},
		{
			driver.OptionNativeTemporalEncoding: adbc.OptionValueEnabled,
			driver.OptionLosslessTimeUnit:       adbc.OptionValueEnabled,
			driver.OptionTimestampTZWithOffset:  adbc.OptionValueEnabled,
		},
	} {
		for scale := 0; scale <= 9; scale++ {
			rec := suite.queryTemporal(scale, opts)
			msg := fmt.Sprintf("%v: scale %d", opts, scale)
			for row, v := range temporalTestValues {
				want := v.Truncate(time.Duration(pow10(9 - scale)))
				midnight := time.Date(want.Year(), want.Month(), want.Day(), 0, 0, 0, 0, time.UTC)
				for col := 1; col <= 4; col++ {
					field := rec.Schema().Field(col)
					logicalType, _ := field.Metadata.GetValue("logicalType")
					got, offset, err := nativeTemporal(field, rec.Column(col), row)
					suite.Require().NoError(err, "%s: %s", msg, field.Name)
					switch logicalType {
					case "TIME":
						suite.Equal(want.Sub(midnight), got.Sub(time.Unix(0, 0).UTC()), "%s: TIME row %d", msg, row)
					case "TIMESTAMP_NTZ", "TIMESTAMP_LTZ":
						suite.True(want.Equal(got), "%s: %s row %d: %s", msg, logicalType, row, got)
					case "TIMESTAMP_TZ":
						suite.True(want.Equal(got), "%s: TZ row %d: %s", msg, row, got)
						suite.EqualValues(330, offset, "%s: TZ offset row %d", msg, row)
					default:
						suite.Failf("unexpected logicalType", "%s: %s: %q", msg, field.Name, logicalType)
					}
				}
			}
			rec.Release()
		}
	}

	// years no Arrow timestamp unit holds with nanoseconds, and a column of
	// another type, which is still converted
	stmt, err := suite.cnxn.NewStatement()
	suite.Require().NoError(err)
	defer validation.CheckedClose(suite.T(), stmt)
	suite.Require().NoError(stmt.SetOption(driver.OptionNativeTemporalEncoding, adbc.OptionValueEnabled))
	suite.Require().NoError(stmt.SetOption(driver.OptionUseHighPrecision, adbc.OptionValueDisabled))
	suite.Require().NoError(stmt.SetSqlQuery(`SELECT
		'9999-12-31 23:59:59.999999999'::TIMESTAMP_NTZ(9) AS ntz,
		'0001-01-01 00:00:00.000000001 -02:30'::TIMESTAMP_TZ(9) AS tz,
		NULL::TIMESTAMP_NTZ(9) AS n,
		1.25::NUMBER(10, 2) AS d`))
	rdr, _, err := stmt.ExecuteQuery(suite.ctx)
	suite.Require().NoError(err)
	defer rdr.Release()
	suite.Require().True(rdr.Next(), "%v", rdr.Err())
	rec := rdr.RecordBatch()
	got, _, err := nativeTemporal(rec.Schema().Field(0), rec.Column(0), 0)
	suite.Require().NoError(err)
	suite.True(time.Date(9999, 12, 31, 23, 59, 59, 999999999, time.UTC).Equal(got), "NTZ: %s", got)
	got, offset, err := nativeTemporal(rec.Schema().Field(1), rec.Column(1), 0)
	suite.Require().NoError(err)
	suite.True(time.Date(0001, 1, 1, 2, 30, 0, 1, time.UTC).Equal(got), "TZ: %s", got)
	suite.EqualValues(-150, offset)
	suite.True(rec.Column(2).IsNull(0))
	suite.Require().Equal(arrow.PrimitiveTypes.Float64, rec.Column(3).DataType())
	suite.Equal(1.25, rec.Column(3).(*array.Float64).Value(0))
}
