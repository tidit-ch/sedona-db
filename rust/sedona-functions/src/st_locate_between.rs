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
use std::{io::Write, sync::Arc};

use arrow_array::builder::BinaryBuilder;
use arrow_schema::DataType;
use datafusion_common::{
    DataFusionError, cast::as_float64_array, error::Result, exec_datafusion_err,
};
use datafusion_expr::{ColumnarValue, Volatility};
use geo_traits::{CoordTrait, Dimensions, GeometryTrait, GeometryType, LineStringTrait};
use sedona_expr::{
    item_crs::ItemCrsKernel,
    scalar_udf::{SedonaScalarKernel, SedonaScalarUDF},
};
use sedona_geometry::wkb_factory::{
    write_wkb_geometrycollection_header, write_wkb_linestring_header,
    write_wkb_multilinestring_header, write_wkb_multipoint_header, write_wkb_point_header,
};
use sedona_schema::{
    datatypes::{SedonaType, WKB_GEOMETRY},
    matchers::ArgMatcher,
};

use crate::executor::WkbExecutor;

/// ST_LocateBetween() scalar UDF implementation
///
/// Native implementation of ST_LocateBetween for geometry: the parts of a linestring
/// whose M value is within a range.
pub fn st_locate_between_udf() -> SedonaScalarUDF {
    SedonaScalarUDF::new(
        "st_locatebetween",
        ItemCrsKernel::wrap_impl(vec![Arc::new(STLocateBetween)]),
        Volatility::Immutable,
    )
}

#[derive(Debug)]
struct STLocateBetween;

impl SedonaScalarKernel for STLocateBetween {
    fn return_type(&self, args: &[SedonaType]) -> Result<Option<SedonaType>> {
        let matcher = ArgMatcher::new(
            vec![
                ArgMatcher::is_geometry(),
                ArgMatcher::is_numeric(),
                ArgMatcher::is_numeric(),
            ],
            WKB_GEOMETRY,
        );

        matcher.match_args(args)
    }

    fn invoke_batch(
        &self,
        arg_types: &[SedonaType],
        args: &[ColumnarValue],
    ) -> Result<ColumnarValue> {
        let executor = WkbExecutor::new(arg_types, args);
        let mut builder =
            BinaryBuilder::with_capacity(executor.num_iterations(), 64 * executor.num_iterations());

        let arg1_array = args[1]
            .cast_to(&DataType::Float64, None)?
            .to_array(executor.num_iterations())?;
        let arg1_float = as_float64_array(&arg1_array)?;
        let mut arg1_iter = arg1_float.into_iter();

        let arg2_array = args[2]
            .cast_to(&DataType::Float64, None)?
            .to_array(executor.num_iterations())?;
        let arg2_float = as_float64_array(&arg2_array)?;
        let mut arg2_iter = arg2_float.into_iter();

        // Reused across rows. A scalar line is only filled in once.
        let geometry_is_scalar = matches!(args[0], ColumnarValue::Scalar(_));
        let mut clipper = LineClipper::default();

        executor.execute_wkb_void(|maybe_wkb| {
            let maybe_start = arg1_iter.next().unwrap();
            let maybe_end = arg2_iter.next().unwrap();
            match (maybe_wkb, maybe_start, maybe_end) {
                (Some(wkb), Some(start), Some(end)) => {
                    let GeometryType::LineString(line) = wkb.as_type() else {
                        return Err(exec_datafusion_err!(
                            "Input to STLocateBetween must be linestring"
                        ));
                    };
                    let dim = line.dim();
                    if !matches!(dim, Dimensions::Xym | Dimensions::Xyzm) {
                        return Err(exec_datafusion_err!(
                            "Input to STLocateBetween must have M values"
                        ));
                    }
                    if !geometry_is_scalar || clipper.coords.is_empty() {
                        clipper.fill(line);
                    }
                    clipper.segment(start, end, dim);
                    clipper.write(dim, &mut builder)?;
                    builder.append_value([]);
                }
                _ => builder.append_null(),
            }

            Ok(())
        })?;

        executor.finish(Arc::new(builder.finish()))
    }
}

/// A line with M values, and the runs of consecutive points of it within an M range
#[derive(Default)]
struct LineClipper {
    /// The vertices of the line
    coords: Vec<[f64; 4]>,
    /// All the runs found by [LineClipper::segment], back to back
    points: Vec<[f64; 4]>,
    /// Where each run stops in `points`
    ends: Vec<usize>,

    // Settings of the current [LineClipper::segment] call
    lo: f64,
    hi: f64,
    num_dims: usize,
    /// M is the last ordinate, after X, Y and possibly Z
    m_index: usize,
    /// Whether the current run stops at the first vertex of the next segment
    open: bool,
}

impl LineClipper {
    /// Replaces the line with `line`
    pub fn fill(&mut self, line: &impl LineStringTrait<T = f64>) {
        let num_dims = line.dim().size();

        self.coords.clear();
        self.coords.extend(line.coords().map(|coord| {
            let mut values = [0.0; 4];
            for (n, value) in values.iter_mut().enumerate().take(num_dims) {
                *value = coord.nth_or_panic(n);
            }
            values
        }));
    }

    /// Finds the runs of the line with M between `start` and `end`, both included
    ///
    /// Runs start and stop at interpolated points where the line crosses the range.
    /// The order of the bounds doesn't matter, and a NaN bound finds nothing. `dim` must
    /// be the dimensions of the line, and have M.
    pub fn segment(&mut self, start: f64, end: f64, dim: Dimensions) {
        self.points.clear();
        self.ends.clear();
        self.open = false;
        if start.is_nan() || end.is_nan() {
            return;
        }

        (self.lo, self.hi) = if start <= end {
            (start, end)
        } else {
            (end, start)
        };
        self.num_dims = dim.size();
        self.m_index = self.num_dims - 1;

        // A line with a single vertex has no segments
        if let [only] = self.coords[..] {
            if self.lo <= only[self.m_index] && only[self.m_index] <= self.hi {
                self.push(only);
                self.close();
            }
            return;
        }

        for i in 1..self.coords.len() {
            self.clip(self.coords[i - 1], self.coords[i]);
        }
        self.close();
    }

    /// Writes what was found as WKB
    ///
    /// Runs of several points are linestrings, and single-point runs are points. The
    /// result is a linestring if there is one run and it is a line, a multilinestring
    /// for several lines, a multipoint for only points, or otherwise (including when
    /// nothing was found) a geometry collection.
    pub fn write(&self, dim: Dimensions, writer: &mut impl Write) -> Result<()> {
        let num_dims = dim.size();
        let runs = || {
            self.ends.iter().scan(0, |start, &end| {
                let run = &self.points[*start..end];
                *start = end;
                Some(run)
            })
        };
        let num_lines = runs().filter(|run| run.len() > 1).count();
        let num_points = self.ends.len() - num_lines;

        let external = |e| DataFusionError::External(Box::new(e));
        if num_points == 0 && num_lines == 1 {
            // A lone line is written as a linestring, without a wrapper
        } else if num_points == 0 && num_lines > 1 {
            write_wkb_multilinestring_header(writer, dim, num_lines).map_err(external)?;
        } else if num_lines == 0 && num_points > 0 {
            write_wkb_multipoint_header(writer, dim, num_points).map_err(external)?;
        } else {
            write_wkb_geometrycollection_header(writer, dim, self.ends.len()).map_err(external)?;
        }

        for run in runs() {
            if run.len() > 1 {
                write_wkb_linestring_header(writer, dim, run.len()).map_err(external)?;
            } else {
                write_wkb_point_header(writer, dim).map_err(external)?;
            }
            for point in run {
                for value in &point[..num_dims] {
                    writer.write_all(&value.to_le_bytes())?;
                }
            }
        }

        Ok(())
    }

    /// Adds the in-range part of the segment from `first` to `second` to the runs
    fn clip(&mut self, first: [f64; 4], second: [f64; 4]) {
        let (first_m, second_m) = (first[self.m_index], second[self.m_index]);
        let Some((start_m, end_m)) = self.measures_in_range(first_m, second_m) else {
            self.close();
            self.open = false;
            return;
        };

        // Whether the part reaches the vertices, or was cut inside the segment
        let starts_at_first_vertex = start_m == first_m;
        let ends_at_second_vertex = end_m == second_m;
        if self.open && !starts_at_first_vertex {
            self.close();
        }

        let start = if starts_at_first_vertex {
            first
        } else {
            self.interpolate(first, second, start_m)
        };
        let end = if ends_at_second_vertex {
            second
        } else {
            self.interpolate(first, second, end_m)
        };
        // If the run continues, `start` repeats its last point and is skipped
        self.push(start);
        self.push(end);

        self.open = ends_at_second_vertex;
        if !self.open {
            self.close();
        }
    }

    /// The M values where the in-range part of a segment starts and stops, if any
    fn measures_in_range(&self, first_m: f64, second_m: f64) -> Option<(f64, f64)> {
        let (lo, hi) = (self.lo, self.hi);
        let (start_m, end_m, overlaps) = if first_m <= second_m {
            let (start_m, end_m) = (first_m.max(lo), second_m.min(hi));
            (start_m, end_m, start_m <= end_m)
        } else {
            let (start_m, end_m) = (first_m.min(hi), second_m.max(lo));
            (start_m, end_m, start_m >= end_m)
        };
        // NaN makes the comparisons false
        let overlaps = overlaps && !first_m.is_nan() && !second_m.is_nan();
        overlaps.then_some((start_m, end_m))
    }

    /// The point on the segment from `first` to `second` with the given M value
    fn interpolate(&self, first: [f64; 4], second: [f64; 4], measure: f64) -> [f64; 4] {
        let (first_m, second_m) = (first[self.m_index], second[self.m_index]);
        // Divide before multiplying to stay finite for large coordinates
        let fraction = (measure - first_m) / (second_m - first_m);
        let mut values = [0.0; 4];
        for n in 0..self.num_dims {
            values[n] = first[n] + (second[n] - first[n]) * fraction;
        }
        // Avoid rounding drift in M
        values[self.m_index] = measure;
        values
    }

    /// Adds a point to the current run, unless it repeats the last one
    fn push(&mut self, point: [f64; 4]) {
        let run_start = self.ends.last().copied().unwrap_or(0);
        if let Some(last) = self.points[run_start..].last()
            && last[..self.num_dims] == point[..self.num_dims]
        {
            return;
        }
        self.points.push(point);
    }

    /// Ends the current run, if it has any points
    fn close(&mut self) {
        let run_start = self.ends.last().copied().unwrap_or(0);
        if self.points.len() > run_start {
            self.ends.push(self.points.len());
        }
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{ArrayRef, Float64Array};
    use datafusion_expr::ScalarUDF;
    use rstest::rstest;
    use sedona_schema::datatypes::{WKB_GEOMETRY_ITEM_CRS, WKB_VIEW_GEOMETRY};
    use sedona_testing::{
        compare::{assert_array_equal, assert_scalar_equal_wkb_geometry},
        create::{create_array, create_scalar_value},
        testers::ScalarUdfTester,
    };

    use super::*;

    fn tester(sedona_type: SedonaType) -> ScalarUdfTester {
        ScalarUdfTester::new(
            st_locate_between_udf().into(),
            vec![
                sedona_type,
                SedonaType::Arrow(DataType::Float64),
                SedonaType::Arrow(DataType::Float64),
            ],
        )
    }

    #[test]
    fn udf_metadata() {
        let udf: ScalarUDF = st_locate_between_udf().into();
        assert_eq!(udf.name(), "st_locatebetween");
    }

    #[rstest]
    fn udf(#[values(WKB_GEOMETRY, WKB_VIEW_GEOMETRY)] sedona_type: SedonaType) {
        let tester = tester(sedona_type);
        assert_eq!(tester.return_type().unwrap(), WKB_GEOMETRY);

        let line = "LINESTRING M (0 0 10, 0 2 12, 4 2 16)";
        let cases = [
            // A range before the start or after the end of the measures finds nothing
            (line, 1.0, 5.0, "GEOMETRYCOLLECTION M EMPTY"),
            (line, 9.0, 9.999, "GEOMETRYCOLLECTION M EMPTY"),
            (line, 20.0, 30.0, "GEOMETRYCOLLECTION M EMPTY"),
            (line, 16.001, 20.0, "GEOMETRYCOLLECTION M EMPTY"),
            // A range that contains all the measures gives the whole line
            (line, 0.0, 100.0, "LINESTRING M (0 0 10, 0 2 12, 4 2 16)"),
            // A range that starts before the line stops at an interpolated point
            (line, 5.0, 11.0, "LINESTRING M (0 0 10, 0 1 11)"),
            // A range that ends after the line starts at an interpolated point
            (line, 14.0, 20.0, "LINESTRING M (2 2 14, 4 2 16)"),
            // A range inside the line starts and stops at interpolated points, and keeps
            // the vertices between them
            (line, 11.0, 14.0, "LINESTRING M (0 1 11, 0 2 12, 2 2 14)"),
            (line, 10.5, 11.5, "LINESTRING M (0 0.5 10.5, 0 1.5 11.5)"),
            // A range with the measures of vertices as its bounds gives exactly those vertices
            (line, 10.0, 12.0, "LINESTRING M (0 0 10, 0 2 12)"),
            (line, 12.0, 16.0, "LINESTRING M (0 2 12, 4 2 16)"),
            (line, 10.0, 16.0, "LINESTRING M (0 0 10, 0 2 12, 4 2 16)"),
            // A range of a single measure gives a point, interpolated or at a vertex
            (line, 11.0, 11.0, "MULTIPOINT M ((0 1 11))"),
            (line, 12.0, 12.0, "MULTIPOINT M ((0 2 12))"),
            (line, 10.0, 10.0, "MULTIPOINT M ((0 0 10))"),
            (line, 16.0, 16.0, "MULTIPOINT M ((4 2 16))"),
            // The order of the bounds doesn't matter
            (line, 14.0, 11.0, "LINESTRING M (0 1 11, 0 2 12, 2 2 14)"),
            // A NaN bound finds nothing
            (line, f64::NAN, 14.0, "GEOMETRYCOLLECTION M EMPTY"),
            (line, 11.0, f64::NAN, "GEOMETRYCOLLECTION M EMPTY"),
            // M values that decrease along the line are clipped in the same way
            (
                "LINESTRING M (0 0 20, 0 4 10)",
                12.0,
                15.0,
                "LINESTRING M (0 2 15, 0 3.2 12)",
            ),
        ];
        for (line, start, end, expected) in cases {
            assert_scalar_equal_wkb_geometry(
                &tester
                    .invoke_scalar_scalar_scalar(line, start, end)
                    .unwrap(),
                Some(expected),
            );
        }
    }

    #[rstest]
    fn udf_multiple_parts(#[values(WKB_GEOMETRY, WKB_VIEW_GEOMETRY)] sedona_type: SedonaType) {
        let tester = tester(sedona_type);

        let cases = [
            // The line leaves the range and comes back, which gives two linestrings
            (
                "LINESTRING M (0 0 1, 2 0 3, 4 0 1)",
                1.0,
                1.5,
                "MULTILINESTRING M ((0 0 1, 0.5 0 1.5), (3.5 0 1.5, 4 0 1))",
            ),
            // The line goes through the range and back, which gives a single linestring
            (
                "LINESTRING M (0 0 1, 2 0 3, 4 0 1)",
                2.0,
                3.0,
                "LINESTRING M (1 0 2, 2 0 3, 3 0 2)",
            ),
            // The line only touches the range at a vertex, which gives a point
            (
                "LINESTRING M (0 0 1, 2 0 5, 4 0 1)",
                5.0,
                6.0,
                "MULTIPOINT M ((2 0 5))",
            ),
            // The line touches the range twice, which gives two points
            (
                "LINESTRING M (0 0 5, 1 0 6, 2 0 4, 3 0 6)",
                6.0,
                7.0,
                "MULTIPOINT M ((1 0 6), (3 0 6))",
            ),
            // A point and a linestring together give a geometry collection
            (
                "LINESTRING M (0 0 5, 1 0 6, 2 0 4, 3 0 6, 4 0 7)",
                6.0,
                7.0,
                "GEOMETRYCOLLECTION M (POINT M (1 0 6), LINESTRING M (3 0 6, 4 0 7))",
            ),
            // A stationary stretch (the same M value twice) is kept as a whole
            (
                "LINESTRING M (0 0 5, 1 0 5, 2 0 7)",
                5.0,
                5.0,
                "LINESTRING M (0 0 5, 1 0 5)",
            ),
            (
                "LINESTRING M (0 0 5, 1 0 5, 2 0 7)",
                4.0,
                6.0,
                "LINESTRING M (0 0 5, 1 0 5, 1.5 0 6)",
            ),
            // A line with a single vertex is found if its measure is in the range
            ("LINESTRING M (3 4 7)", 6.0, 8.0, "MULTIPOINT M ((3 4 7))"),
            (
                "LINESTRING M (3 4 7)",
                8.0,
                9.0,
                "GEOMETRYCOLLECTION M EMPTY",
            ),
        ];
        for (line, start, end, expected) in cases {
            assert_scalar_equal_wkb_geometry(
                &tester
                    .invoke_scalar_scalar_scalar(line, start, end)
                    .unwrap(),
                Some(expected),
            );
        }
    }

    #[rstest]
    fn udf_invoke_item_crs(#[values(WKB_GEOMETRY_ITEM_CRS.clone())] sedona_type: SedonaType) {
        let tester = ScalarUdfTester::new(
            st_locate_between_udf().into(),
            vec![
                sedona_type.clone(),
                SedonaType::Arrow(DataType::Float64),
                SedonaType::Arrow(DataType::Float64),
            ],
        );
        tester.assert_return_type(sedona_type);

        let result = tester
            .invoke_scalar_scalar_scalar("LINESTRING M (0 0 10, 0 2 12)", 10.0, 11.0)
            .unwrap();
        tester.assert_scalar_result_equals(result, "LINESTRING M (0 0 10, 0 1 11)");
    }

    #[rstest]
    fn udf_zm(#[values(WKB_GEOMETRY, WKB_VIEW_GEOMETRY)] sedona_type: SedonaType) {
        let tester = tester(sedona_type.clone());

        // Z is interpolated along with X and Y
        let line = "LINESTRING ZM (0 0 10 100, 0 2 20 120, 4 2 20 140)";
        let cases = [
            (line, 90.0, 95.0, "GEOMETRYCOLLECTION ZM EMPTY"),
            (
                line,
                110.0,
                130.0,
                "LINESTRING ZM (0 1 15 110, 0 2 20 120, 2 2 20 130)",
            ),
            (line, 130.0, 130.0, "MULTIPOINT ZM ((2 2 20 130))"),
        ];
        for (line, start, end, expected) in cases {
            assert_scalar_equal_wkb_geometry(
                &tester
                    .invoke_scalar_scalar_scalar(line, start, end)
                    .unwrap(),
                Some(expected),
            );
        }

        // Arrays, with nulls in each of the arguments
        let lines = create_array(
            &[
                Some("LINESTRING M (0 0 10, 0 2 12)"),
                Some("LINESTRING ZM (0 0 10 100, 0 2 20 120)"),
                None,
                Some("LINESTRING M (0 0 10, 4 0 14)"),
                Some("LINESTRING M (0 0 10, 4 0 14)"),
                Some("LINESTRING M (0 0 10, 4 0 14)"),
            ],
            &sedona_type,
        );
        let starts: ArrayRef = Arc::new(Float64Array::from(vec![
            Some(10.0),
            Some(100.0),
            Some(10.0),
            None,
            Some(99.0),
            Some(12.0),
        ]));
        let ends: ArrayRef = Arc::new(Float64Array::from(vec![
            Some(11.0),
            Some(110.0),
            Some(11.0),
            Some(11.0),
            None,
            Some(20.0),
        ]));
        let expected = create_array(
            &[
                Some("LINESTRING M (0 0 10, 0 1 11)"),
                Some("LINESTRING ZM (0 0 10 100, 0 1 15 110)"),
                None,
                None,
                None,
                Some("LINESTRING M (2 0 12, 4 0 14)"),
            ],
            &WKB_GEOMETRY,
        );
        assert_array_equal(
            &tester.invoke_arrays(vec![lines, starts, ends]).unwrap(),
            &expected,
        );
    }

    #[rstest]
    fn udf_scalar_line(#[values(WKB_GEOMETRY, WKB_VIEW_GEOMETRY)] sedona_type: SedonaType) {
        let tester = tester(sedona_type.clone());

        let line = create_scalar_value(Some("LINESTRING M (0 0 10, 1 0 13, 1 2 14)"), &sedona_type);
        let starts: ArrayRef = Arc::new(Float64Array::from(vec![
            Some(10.0),
            Some(11.5),
            None,
            Some(9.0),
            Some(14.0),
            Some(20.0),
        ]));
        let ends: ArrayRef = Arc::new(Float64Array::from(vec![
            Some(11.5),
            Some(13.5),
            Some(13.0),
            Some(9.5),
            Some(14.0),
            Some(30.0),
        ]));
        let expected = create_array(
            &[
                Some("LINESTRING M (0 0 10, 0.5 0 11.5)"),
                Some("LINESTRING M (0.5 0 11.5, 1 0 13, 1 1 13.5)"),
                None,
                Some("GEOMETRYCOLLECTION M EMPTY"),
                Some("MULTIPOINT M ((1 2 14))"),
                Some("GEOMETRYCOLLECTION M EMPTY"),
            ],
            &WKB_GEOMETRY,
        );
        let result = tester
            .invoke(vec![
                line,
                ColumnarValue::Array(starts),
                ColumnarValue::Array(ends),
            ])
            .unwrap();
        assert_array_equal(&result.to_array(6).unwrap(), &expected);
    }

    #[rstest]
    fn udf_empty_line(#[values(WKB_GEOMETRY, WKB_VIEW_GEOMETRY)] sedona_type: SedonaType) {
        let tester = tester(sedona_type);

        // An empty line has nothing in any range, and the empty result keeps the
        // dimensions of the line
        for (line, expected) in [
            ("LINESTRING M EMPTY", "GEOMETRYCOLLECTION M EMPTY"),
            ("LINESTRING ZM EMPTY", "GEOMETRYCOLLECTION ZM EMPTY"),
        ] {
            for (start, end) in [(0.0, 10.0), (-1.0, 1.0), (f64::NAN, 1.0)] {
                assert_scalar_equal_wkb_geometry(
                    &tester
                        .invoke_scalar_scalar_scalar(line, start, end)
                        .unwrap(),
                    Some(expected),
                );
            }
        }

        // An empty line without an M value still has nothing to locate between
        let err = tester
            .invoke_scalar_scalar_scalar("LINESTRING EMPTY", 0.0, 1.0)
            .unwrap_err();
        assert!(err.to_string().contains("must have M values"));
    }

    #[test]
    fn udf_errors() {
        let tester = tester(WKB_GEOMETRY);

        let err = tester
            .invoke_scalar_scalar_scalar("POINT M (0 0 1)", 0.0, 1.0)
            .unwrap_err();
        assert!(err.to_string().contains("must be linestring"));

        // Without an M value there is nothing to locate between
        for line in ["LINESTRING (0 0, 1 1)", "LINESTRING Z (0 0 1, 1 1 2)"] {
            let err = tester
                .invoke_scalar_scalar_scalar(line, 0.0, 1.0)
                .unwrap_err();
            assert!(err.to_string().contains("must have M values"));
        }
    }
}
