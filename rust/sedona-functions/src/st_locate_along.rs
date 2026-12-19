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
use sedona_geometry::wkb_factory::{write_wkb_empty_point, write_wkb_point_header};
use sedona_schema::{
    datatypes::{SedonaType, WKB_GEOMETRY},
    matchers::ArgMatcher,
};

use crate::executor::WkbExecutor;

/// ST_LocateAlong() scalar UDF implementation
///
/// Native implementation of ST_LocateAlong for geometry: the point on a linestring
/// with M values whose M value is the given measure.
pub fn st_locate_along_udf() -> SedonaScalarUDF {
    SedonaScalarUDF::new(
        "st_locatealong",
        ItemCrsKernel::wrap_impl(vec![Arc::new(STLocateAlong)]),
        Volatility::Immutable,
    )
}

#[derive(Debug)]
struct STLocateAlong;

impl SedonaScalarKernel for STLocateAlong {
    fn return_type(&self, args: &[SedonaType]) -> Result<Option<SedonaType>> {
        let matcher = ArgMatcher::new(
            vec![ArgMatcher::is_geometry(), ArgMatcher::is_numeric()],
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
            BinaryBuilder::with_capacity(executor.num_iterations(), 25 * executor.num_iterations());

        let arg1_array = args[1]
            .cast_to(&DataType::Float64, None)?
            .to_array(executor.num_iterations())?;
        let arg1_float = as_float64_array(&arg1_array)?;
        let mut arg1_iter = arg1_float.into_iter();

        // Reused for every line to avoid allocating per row. A scalar geometry is
        // the same line in every row, so it is only filled in once.
        let geometry_is_scalar = matches!(args[0], ColumnarValue::Scalar(_));
        let mut prepared = PointLocator::default();

        executor.execute_wkb_void(|maybe_wkb| {
            let maybe_measure = arg1_iter.next().unwrap();
            match (maybe_wkb, maybe_measure) {
                (Some(wkb), Some(measure)) => {
                    let GeometryType::LineString(line) = wkb.as_type() else {
                        return Err(exec_datafusion_err!(
                            "Input to STLocateAlong must be linestring"
                        ));
                    };
                    let dim = line.dim();
                    if !matches!(dim, Dimensions::Xym | Dimensions::Xyzm) {
                        return Err(exec_datafusion_err!(
                            "Input to STLocateAlong must have M values"
                        ));
                    }
                    if !geometry_is_scalar || prepared.coords.is_empty() {
                        prepared.fill(line);
                    }
                    prepared.write_point(measure, dim, &mut builder)?;
                    builder.append_value([]);
                }
                _ => builder.append_null(),
            }

            Ok(())
        })?;

        executor.finish(Arc::new(builder.finish()))
    }
}

/// The vertices of a line that has an M value
#[derive(Default)]
struct PointLocator {
    coords: Vec<[f64; 4]>,
}

impl PointLocator {
    /// Replaces the contents with the vertices of `line`
    fn fill(&mut self, line: &impl LineStringTrait<T = f64>) {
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

    /// Writes the point of the line whose M value is `measure` as a WKB point
    ///
    /// The point has the dimensions of the line. If the measure is the M value of a
    /// vertex, the result is that vertex. If it lies strictly between the M values of
    /// two consecutive vertices, the result is interpolated linearly between them. If
    /// the line reaches the measure more than once, the first such point along the
    /// line is used. A measure that the line never reaches (before its start, after its
    /// end, or NaN), and an empty line, give an empty point.
    ///
    /// `dim` must have an M value.
    fn write_point(&self, measure: f64, dim: Dimensions, writer: &mut impl Write) -> Result<()> {
        let num_dims = dim.size();
        // M is the last ordinate, after X, Y and possibly Z
        let m_index = num_dims - 1;

        let Some(point) = self.locate(measure, num_dims, m_index) else {
            return write_wkb_empty_point(writer, dim)
                .map_err(|e| DataFusionError::External(Box::new(e)));
        };

        write_wkb_point_header(writer, dim).map_err(|e| DataFusionError::External(Box::new(e)))?;
        for value in &point[..num_dims] {
            writer.write_all(&value.to_le_bytes())?;
        }

        Ok(())
    }

    /// The first point along the line whose M value is `measure`, if there is one
    fn locate(&self, measure: f64, num_dims: usize, m_index: usize) -> Option<[f64; 4]> {
        for (i, &start) in self.coords.iter().enumerate() {
            // Returning vertices as they are keeps their coordinates exact
            if start[m_index] == measure {
                return Some(start);
            }

            let Some(&end) = self.coords.get(i + 1) else {
                continue;
            };

            // The measure is strictly between the two M values, whichever of them is larger.
            // Equal M values on a segment can't contain it, and a vertex that equals it was
            // already returned above or is returned on the next step.
            let (start_m, end_m) = (start[m_index], end[m_index]);
            let between =
                (start_m < measure && measure < end_m) || (end_m < measure && measure < start_m);
            if between {
                // Dividing before multiplying keeps the result finite for large coordinates
                let fraction = (measure - start_m) / (end_m - start_m);
                let mut values = [0.0; 4];
                for n in 0..num_dims {
                    values[n] = start[n] + (end[n] - start[n]) * fraction;
                }
                // Avoid rounding drift in the measure itself
                values[m_index] = measure;
                return Some(values);
            }
        }

        None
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
        create::create_array,
        testers::ScalarUdfTester,
    };

    use super::*;

    #[test]
    fn udf_metadata() {
        let udf: ScalarUDF = st_locate_along_udf().into();
        assert_eq!(udf.name(), "st_locatealong");
    }

    #[rstest]
    fn udf(#[values(WKB_GEOMETRY, WKB_VIEW_GEOMETRY)] sedona_type: SedonaType) {
        let tester = ScalarUdfTester::new(
            st_locate_along_udf().into(),
            vec![sedona_type, SedonaType::Arrow(DataType::Float64)],
        );

        assert_eq!(tester.return_type().unwrap(), WKB_GEOMETRY);

        let line = "LINESTRING M (0 0 10, 0 2 12, 4 2 16)";
        let cases = [
            // Before the start and after the end of the measures there is no point
            (line, 5.0, "POINT M EMPTY"),
            (line, 9.999, "POINT M EMPTY"),
            (line, 20.0, "POINT M EMPTY"),
            (line, 16.001, "POINT M EMPTY"),
            // A measure that is exactly the M value of a vertex gives that vertex
            (line, 10.0, "POINT M (0 0 10)"),
            (line, 12.0, "POINT M (0 2 12)"),
            (line, 16.0, "POINT M (4 2 16)"),
            // A measure between two vertices is interpolated, in either segment
            (line, 11.0, "POINT M (0 1 11)"),
            (line, 10.5, "POINT M (0 0.5 10.5)"),
            (line, 14.0, "POINT M (2 2 14)"),
            // A NaN measure is never reached
            (line, f64::NAN, "POINT M EMPTY"),
            // The segments don't need evenly spaced M values or lengths
            ("LINESTRING M (0 0 0, 10 0 100)", 25.0, "POINT M (2.5 0 25)"),
            // M values that decrease along the line are interpolated too
            ("LINESTRING M (0 0 20, 0 4 10)", 15.0, "POINT M (0 2 15)"),
            // If the line reaches a measure more than once, the first point along it is used
            ("LINESTRING M (0 0 1, 2 0 3, 4 0 1)", 2.0, "POINT M (1 0 2)"),
            ("LINESTRING M (0 0 1, 2 0 3, 4 0 1)", 1.0, "POINT M (0 0 1)"),
            // A stationary stretch (same M value twice) gives its first vertex
            ("LINESTRING M (0 0 5, 1 0 5, 2 0 7)", 5.0, "POINT M (0 0 5)"),
            // A line with a single vertex only has that vertex's measure
            ("LINESTRING M (3 4 7)", 7.0, "POINT M (3 4 7)"),
            ("LINESTRING M (3 4 7)", 8.0, "POINT M EMPTY"),
            // An empty line has no points
            ("LINESTRING M EMPTY", 1.0, "POINT M EMPTY"),
        ];
        for (line, measure, expected) in cases {
            assert_scalar_equal_wkb_geometry(
                &tester.invoke_scalar_scalar(line, measure).unwrap(),
                Some(expected),
            );
        }
    }

    #[rstest]
    fn udf_invoke_item_crs(#[values(WKB_GEOMETRY_ITEM_CRS.clone())] sedona_type: SedonaType) {
        let tester = ScalarUdfTester::new(
            st_locate_along_udf().into(),
            vec![sedona_type.clone(), SedonaType::Arrow(DataType::Float64)],
        );
        tester.assert_return_type(sedona_type);

        let result = tester
            .invoke_scalar_scalar("LINESTRING M (0 0 10, 0 2 12)", 11.0)
            .unwrap();
        tester.assert_scalar_result_equals(result, "POINT M (0 1 11)");
    }

    #[rstest]
    fn udf_zm(#[values(WKB_GEOMETRY, WKB_VIEW_GEOMETRY)] sedona_type: SedonaType) {
        let tester = ScalarUdfTester::new(
            st_locate_along_udf().into(),
            vec![sedona_type.clone(), SedonaType::Arrow(DataType::Float64)],
        );

        // Z is interpolated along with X and Y, and M is the measure that was asked for
        let line = "LINESTRING ZM (0 0 10 100, 0 2 20 120, 4 2 20 140)";
        let cases = [
            (line, 90.0, "POINT ZM EMPTY"),
            (line, 150.0, "POINT ZM EMPTY"),
            (line, 100.0, "POINT ZM (0 0 10 100)"),
            (line, 120.0, "POINT ZM (0 2 20 120)"),
            (line, 140.0, "POINT ZM (4 2 20 140)"),
            (line, 110.0, "POINT ZM (0 1 15 110)"),
            (line, 130.0, "POINT ZM (2 2 20 130)"),
        ];
        for (line, measure, expected) in cases {
            assert_scalar_equal_wkb_geometry(
                &tester.invoke_scalar_scalar(line, measure).unwrap(),
                Some(expected),
            );
        }

        let lines = create_array(
            &[
                Some("LINESTRING M (0 0 10, 0 2 12)"),
                Some("LINESTRING ZM (0 0 10 100, 0 2 20 120)"),
                None,
                Some("LINESTRING M (0 0 10, 4 0 14)"),
                Some("LINESTRING M (0 0 10, 4 0 14)"),
            ],
            &sedona_type,
        );
        let measures: ArrayRef = Arc::new(Float64Array::from(vec![
            Some(11.0),
            Some(110.0),
            Some(11.0),
            None,
            Some(99.0),
        ]));
        let expected = create_array(
            &[
                Some("POINT M (0 1 11)"),
                Some("POINT ZM (0 1 15 110)"),
                None,
                None,
                Some("POINT M EMPTY"),
            ],
            &WKB_GEOMETRY,
        );
        assert_array_equal(
            &tester.invoke_arrays(vec![lines, measures]).unwrap(),
            &expected,
        );
    }

    #[rstest]
    fn udf_scalar_line(#[values(WKB_GEOMETRY, WKB_VIEW_GEOMETRY)] sedona_type: SedonaType) {
        let tester = ScalarUdfTester::new(
            st_locate_along_udf().into(),
            vec![sedona_type, SedonaType::Arrow(DataType::Float64)],
        );

        let measures: ArrayRef = Arc::new(Float64Array::from(vec![
            Some(10.0),
            Some(11.5),
            None,
            Some(f64::NAN),
            Some(9.0),
            Some(14.0),
            Some(15.0),
        ]));
        let expected = create_array(
            &[
                Some("POINT M (0 0 10)"),
                Some("POINT M (0.5 0 11.5)"),
                None,
                Some("POINT M EMPTY"),
                Some("POINT M EMPTY"),
                Some("POINT M (1 2 14)"),
                Some("POINT M EMPTY"),
            ],
            &WKB_GEOMETRY,
        );
        assert_array_equal(
            &tester
                .invoke_scalar_array("LINESTRING M (0 0 10, 1 0 13, 1 2 14)", measures)
                .unwrap(),
            &expected,
        );
    }

    #[rstest]
    fn udf_empty_line(#[values(WKB_GEOMETRY, WKB_VIEW_GEOMETRY)] sedona_type: SedonaType) {
        let tester = ScalarUdfTester::new(
            st_locate_along_udf().into(),
            vec![sedona_type.clone(), SedonaType::Arrow(DataType::Float64)],
        );

        // An empty line has no point at any measure, and the empty point keeps the
        // dimensions of the line
        for (line, expected) in [
            ("LINESTRING M EMPTY", "POINT M EMPTY"),
            ("LINESTRING ZM EMPTY", "POINT ZM EMPTY"),
        ] {
            for measure in [0.0, 10.0, -1.0, f64::NAN] {
                assert_scalar_equal_wkb_geometry(
                    &tester.invoke_scalar_scalar(line, measure).unwrap(),
                    Some(expected),
                );
            }
        }

        // The same holds for empty lines mixed with other rows in an array
        let lines = create_array(
            &[
                Some("LINESTRING M EMPTY"),
                Some("LINESTRING M (0 0 10, 0 2 12)"),
                Some("LINESTRING M EMPTY"),
            ],
            &sedona_type,
        );
        let measures: ArrayRef =
            Arc::new(Float64Array::from(vec![Some(11.0), Some(11.0), Some(12.0)]));
        let expected = create_array(
            &[
                Some("POINT M EMPTY"),
                Some("POINT M (0 1 11)"),
                Some("POINT M EMPTY"),
            ],
            &WKB_GEOMETRY,
        );
        assert_array_equal(
            &tester.invoke_arrays(vec![lines, measures]).unwrap(),
            &expected,
        );

        // An empty line without an M value still has nothing to locate along
        let err = tester
            .invoke_scalar_scalar("LINESTRING EMPTY", 1.0)
            .unwrap_err();
        assert!(err.to_string().contains("must have M values"));
    }

    #[test]
    fn udf_errors() {
        let tester = ScalarUdfTester::new(
            st_locate_along_udf().into(),
            vec![WKB_GEOMETRY, SedonaType::Arrow(DataType::Float64)],
        );

        let err = tester
            .invoke_scalar_scalar("POINT M (0 0 1)", 1.0)
            .unwrap_err();
        assert!(err.to_string().contains("must be linestring"));

        // Without an M value there is nothing to locate along
        for line in ["LINESTRING (0 0, 1 1)", "LINESTRING Z (0 0 1, 1 1 2)"] {
            let err = tester.invoke_scalar_scalar(line, 1.0).unwrap_err();
            assert!(err.to_string().contains("must have M values"));
        }
    }
}
