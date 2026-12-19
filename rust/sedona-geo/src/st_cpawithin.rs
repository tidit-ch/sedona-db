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
use std::sync::Arc;

use arrow_array::builder::BooleanBuilder;
use arrow_schema::DataType;
use datafusion_common::{cast::as_float64_array, error::Result, exec_datafusion_err};
use datafusion_expr::ColumnarValue;
use geo_traits::{CoordTrait, Dimensions, GeometryTrait, GeometryType, LineStringTrait};
use geo_types::Coord;
use sedona_expr::{
    item_crs::ItemCrsKernel,
    scalar_udf::{ScalarKernelRef, SedonaScalarKernel},
};
use sedona_functions::executor::WkbExecutor;
use sedona_geo_generic_alg::{Distance, Euclidean};
use sedona_geometry::interpolate::lerp;
use sedona_schema::{datatypes::SedonaType, matchers::ArgMatcher};
use wkb::reader::Wkb;

/// ST_CPAWithin() implementation using [Euclidean] distance
pub fn st_cpawithin_impl() -> Vec<ScalarKernelRef> {
    ItemCrsKernel::wrap_impl(STCPAWithin {})
}

#[derive(Debug)]
struct STCPAWithin {}

impl SedonaScalarKernel for STCPAWithin {
    fn return_type(&self, args: &[SedonaType]) -> Result<Option<SedonaType>> {
        let matcher = ArgMatcher::new(
            vec![
                ArgMatcher::is_geometry(),
                ArgMatcher::is_geometry(),
                ArgMatcher::is_numeric(),
            ],
            SedonaType::Arrow(DataType::Boolean),
        );

        matcher.match_args(args)
    }

    fn invoke_batch(
        &self,
        arg_types: &[SedonaType],
        args: &[ColumnarValue],
    ) -> Result<ColumnarValue> {
        let executor = WkbExecutor::new(arg_types, args);
        let mut builder = BooleanBuilder::with_capacity(executor.num_iterations());

        let arg2_array = args[2]
            .cast_to(&DataType::Float64, None)?
            .to_array(executor.num_iterations())?;
        let arg2_float = as_float64_array(&arg2_array)?;
        let mut arg2_iter = arg2_float.into_iter();

        // Reused across rows
        let mut first = Trajectory::default();
        let mut second = Trajectory::default();
        let mut times = Vec::new();

        executor.execute_wkb_wkb_void(|maybe_wkb0, maybe_wkb1| {
            match (maybe_wkb0, maybe_wkb1, arg2_iter.next().unwrap()) {
                (Some(wkb0), Some(wkb1), Some(max_distance)) => {
                    first.fill(wkb0)?;
                    second.fill(wkb1)?;
                    builder.append_value(first.within(&second, max_distance, &mut times));
                }
                _ => builder.append_null(),
            }

            Ok(())
        })?;

        executor.finish(Arc::new(builder.finish()))
    }
}

/// A valid trajectory: a linestring whose M values (the times) strictly increase
#[derive(Default)]
struct Trajectory {
    /// X, Y, Z and M of each vertex. Z is 0 if the trajectory has none.
    coords: Vec<[f64; 4]>,
    has_z: bool,
}

impl Trajectory {
    /// Replaces the trajectory with `wkb`, or fails if `wkb` isn't a valid trajectory
    fn fill(&mut self, wkb: &Wkb) -> Result<()> {
        let line = match wkb.as_type() {
            GeometryType::LineString(line) => line,
            GeometryType::MultiLineString(_) | GeometryType::GeometryCollection(_) => {
                return Err(exec_datafusion_err!(
                    "Input to ST_CPAWithin must be a single trajectory, but it has several parts"
                ));
            }
            _ => {
                return Err(exec_datafusion_err!(
                    "Input to ST_CPAWithin must be a trajectory (a linestring with M values)"
                ));
            }
        };
        let dim = line.dim();
        self.has_z = match dim {
            Dimensions::Xym => false,
            Dimensions::Xyzm => true,
            _ => {
                return Err(exec_datafusion_err!(
                    "Input to ST_CPAWithin must be a trajectory: it has no M values"
                ));
            }
        };

        self.coords.clear();
        self.coords.extend(line.coords().map(|c| {
            if self.has_z {
                [
                    c.nth_or_panic(0),
                    c.nth_or_panic(1),
                    c.nth_or_panic(2),
                    c.nth_or_panic(3),
                ]
            } else {
                [c.nth_or_panic(0), c.nth_or_panic(1), 0.0, c.nth_or_panic(2)]
            }
        }));

        if self.coords.is_empty() {
            return Err(exec_datafusion_err!(
                "Input to ST_CPAWithin must be a trajectory: it is empty"
            ));
        }
        // Written so that a NaN M value is rejected too
        if !self.coords[0][3].is_finite()
            || !self
                .coords
                .windows(2)
                .all(|w| w[0][3] < w[1][3] && w[1][3].is_finite())
        {
            return Err(exec_datafusion_err!(
                "Input to ST_CPAWithin must be a trajectory: its M values must be finite and strictly increasing"
            ));
        }

        Ok(())
    }

    /// The first and last time of the trajectory
    fn time_span(&self) -> (f64, f64) {
        (self.coords[0][3], self.coords[self.coords.len() - 1][3])
    }

    /// The X, Y and Z at time `t`, interpolated between the two vertices around it
    ///
    /// `t` must be within the time span.
    fn position(&self, t: f64) -> [f64; 3] {
        let idx = self.coords.partition_point(|c| c[3] < t);
        let last = self.coords[self.coords.len() - 1];
        let next = self.coords.get(idx).copied().unwrap_or(last);
        if idx == 0 || next[3] == t {
            return [next[0], next[1], next[2]];
        }

        let prev = self.coords[idx - 1];
        let fraction = (t - prev[3]) / (next[3] - prev[3]);
        [
            lerp(prev[0], next[0], fraction),
            lerp(prev[1], next[1], fraction),
            lerp(prev[2], next[2], fraction),
        ]
    }

    /// Whether the two trajectories ever come within `max_distance` of each other
    ///
    /// The distance is 3D if both trajectories have Z, and 2D otherwise. Only the times
    /// when both exist are considered. Both move in a straight line between consecutive
    /// times of either trajectory, so the distance between them is smallest either at
    /// one of those times or at a single time in between, which is found directly.
    /// `times` is a buffer that is reused between calls.
    fn within(&self, other: &Trajectory, max_distance: f64, times: &mut Vec<f64>) -> bool {
        let (start, end) = (
            self.time_span().0.max(other.time_span().0),
            self.time_span().1.min(other.time_span().1),
        );
        if start > end {
            return false;
        }

        // The times where either trajectory has a vertex, within the shared time span
        times.clear();
        times.extend([start, end]);
        times.extend(
            self.coords
                .iter()
                .chain(&other.coords)
                .map(|c| c[3])
                .filter(|&t| start < t && t < end),
        );
        times.sort_unstable_by(f64::total_cmp);
        times.dedup();

        let use_z = self.has_z && other.has_z;
        // The vector from `other` to `self` at time `t`, without Z if it isn't used
        let offset = |t: f64| {
            let (a, b) = (self.position(t), other.position(t));
            [
                a[0] - b[0],
                a[1] - b[1],
                if use_z { a[2] - b[2] } else { 0.0 },
            ]
        };
        let distance_at = |t: f64| {
            let [dx, dy, dz] = offset(t);
            let xy = Euclidean.distance(Coord { x: dx, y: dy }, Coord { x: 0.0, y: 0.0 });
            xy.hypot(dz)
        };

        let mut prev_t = times[0];
        if distance_at(prev_t) <= max_distance {
            return true;
        }
        for &t in &times[1..] {
            if distance_at(t) <= max_distance {
                return true;
            }

            // The offset moves in a straight line from `d0` to `d1`
            let (d0, d1) = (offset(prev_t), offset(t));
            let step = [d1[0] - d0[0], d1[1] - d0[1], d1[2] - d0[2]];
            let step_length_sq = step[0] * step[0] + step[1] * step[1] + step[2] * step[2];
            if step_length_sq > 0.0 {
                // Where along the step the offset is smallest, if strictly inside it
                let s = -(d0[0] * step[0] + d0[1] * step[1] + d0[2] * step[2]) / step_length_sq;
                if 0.0 < s && s < 1.0 && distance_at(lerp(prev_t, t, s)) <= max_distance {
                    return true;
                }
            }
            prev_t = t;
        }

        false
    }
}

#[cfg(test)]
mod tests {
    use arrow_array::{ArrayRef, BooleanArray, Float64Array};
    use datafusion_common::scalar::ScalarValue;
    use rstest::rstest;
    use sedona_expr::scalar_udf::SedonaScalarUDF;
    use sedona_schema::datatypes::{WKB_GEOMETRY, WKB_GEOMETRY_ITEM_CRS, WKB_VIEW_GEOMETRY};
    use sedona_testing::{
        compare::assert_array_equal,
        create::{create_array, create_scalar},
        testers::ScalarUdfTester,
    };

    use super::*;

    fn tester(sedona_type: SedonaType) -> ScalarUdfTester {
        let udf = SedonaScalarUDF::from_impl("st_cpawithin", st_cpawithin_impl());
        ScalarUdfTester::new(
            udf.into(),
            vec![
                sedona_type.clone(),
                sedona_type,
                SedonaType::Arrow(DataType::Float64),
            ],
        )
    }

    fn check(tester: &ScalarUdfTester, a: &str, b: &str, distance: f64, expected: bool) {
        let result = tester.invoke_scalar_scalar_scalar(a, b, distance).unwrap();
        assert_eq!(
            result,
            ScalarValue::Boolean(Some(expected)),
            "{a} / {b} / {distance}"
        );
    }

    #[rstest]
    fn udf(#[values(WKB_GEOMETRY, WKB_VIEW_GEOMETRY)] sedona_type: SedonaType) {
        let tester = tester(sedona_type);
        assert_eq!(
            tester.return_type().unwrap(),
            SedonaType::Arrow(DataType::Boolean)
        );

        // Two trajectories that stay 5 apart
        let a = "LINESTRING M (0 0 0, 10 0 10)";
        let b = "LINESTRING M (0 5 0, 10 5 10)";
        check(&tester, a, b, 5.0, true);
        check(&tester, a, b, 6.0, true);
        check(&tester, a, b, 4.9, false);

        // Vertices at different times are interpolated: the distance is 2 throughout
        let a = "LINESTRING M (0 0 0, 4 0 4, 10 0 10)";
        let b = "LINESTRING M (0 2 0, 10 2 10)";
        check(&tester, a, b, 2.0, true);
        check(&tester, a, b, 1.9, false);
    }

    #[rstest]
    fn udf_overlap(#[values(WKB_GEOMETRY, WKB_VIEW_GEOMETRY)] sedona_type: SedonaType) {
        let tester = tester(sedona_type);

        // No shared time, even though they are at the same place
        let a = "LINESTRING M (0 0 0, 10 0 10)";
        let b = "LINESTRING M (0 0 20, 10 0 30)";
        check(&tester, a, b, 100.0, false);
        check(&tester, b, a, 100.0, false);

        // Only the part of the time span that is shared counts: from time 5 to 10 the
        // offset is always (-5, 3), and the distance at times 0 to 5 is not considered
        let a = "LINESTRING M (0 0 0, 10 0 10)";
        let b = "LINESTRING M (0 3 5, 10 3 15)";
        check(&tester, a, b, 6.0, true);
        check(&tester, a, b, 5.8, false);

        // A single shared time
        let a = "LINESTRING M (0 0 0, 10 0 10)";
        let b = "LINESTRING M (10 4 10, 20 4 20)";
        check(&tester, a, b, 4.0, true);
        check(&tester, a, b, 3.9, false);
        check(&tester, b, a, 4.0, true);
    }

    #[rstest]
    fn udf_closest_approach_between_vertices(
        #[values(WKB_GEOMETRY, WKB_VIEW_GEOMETRY)] sedona_type: SedonaType,
    ) {
        let tester = tester(sedona_type);

        // They pass through each other at time 5, while 10 apart at times 0 and 10
        let a = "LINESTRING M (0 0 0, 10 0 10)";
        let b = "LINESTRING M (10 0 0, 0 0 10)";
        check(&tester, a, b, 0.0, true);

        // The closest approach is 1 at time 5, between vertices at times 0 and 10
        let b = "LINESTRING M (10 1 0, 0 1 10)";
        check(&tester, a, b, 1.0, true);
        check(&tester, a, b, 0.9, false);

        // They move apart, so the closest they get is at the start
        let a = "LINESTRING M (0 0 0, 10 0 10)";
        let b = "LINESTRING M (0 1 0, 0 10 10)";
        check(&tester, a, b, 1.0, true);
        check(&tester, a, b, 0.9, false);
    }

    #[rstest]
    fn udf_3d(#[values(WKB_GEOMETRY, WKB_VIEW_GEOMETRY)] sedona_type: SedonaType) {
        let tester = tester(sedona_type);

        // Constant offset of 3 in Z
        let a = "LINESTRING ZM (0 0 0 0, 10 0 0 10)";
        let b = "LINESTRING ZM (0 0 3 0, 10 0 3 10)";
        check(&tester, a, b, 3.0, true);
        check(&tester, a, b, 2.9, false);

        // A constant offset of (3, 4, 12) is 13 away
        let a = "LINESTRING ZM (0 0 0 0, 10 0 0 10)";
        let b = "LINESTRING ZM (3 4 12 0, 13 4 12 10)";
        check(&tester, a, b, 13.0, true);
        check(&tester, a, b, 12.9, false);

        // They cross in X and Y at time 5, but 4 apart in Z: a 2D check would give 0
        let a = "LINESTRING ZM (0 0 0 0, 10 0 0 10)";
        let b = "LINESTRING ZM (10 0 4 0, 0 0 4 10)";
        check(&tester, a, b, 4.0, true);
        check(&tester, a, b, 3.9, false);

        // Z moving too: both rise, a faster than b, so the Z gap closes at time 10
        let a = "LINESTRING ZM (0 0 0 0, 0 0 10 10)";
        let b = "LINESTRING ZM (0 0 5 0, 0 0 10 10)";
        check(&tester, a, b, 0.0, true);
    }

    #[rstest]
    fn udf_zm_and_single_vertex(
        #[values(WKB_GEOMETRY, WKB_VIEW_GEOMETRY)] sedona_type: SedonaType,
    ) {
        let tester = tester(sedona_type);

        // With Z on both, the distance is 3D: the offset is 5 in Y and 100 in Z
        let a = "LINESTRING ZM (0 0 100 0, 10 0 100 10)";
        let b = "LINESTRING ZM (0 5 0 0, 10 5 0 10)";
        check(&tester, a, b, 100.2, true);
        check(&tester, a, b, 100.0, false);

        // With Z on only one of them, Z is ignored
        let c = "LINESTRING M (0 5 0, 10 5 10)";
        check(&tester, a, c, 5.0, true);
        check(&tester, a, c, 4.9, false);
        check(&tester, c, a, 5.0, true);

        // A trajectory with a single vertex is a single moment
        let a = "LINESTRING M (5 5 5)";
        let b = "LINESTRING M (0 5 0, 10 5 10)";
        check(&tester, a, b, 0.0, true);
        check(&tester, b, a, 0.0, true);
        let a = "LINESTRING M (5 8 5)";
        check(&tester, a, b, 3.0, true);
        check(&tester, a, b, 2.9, false);
        let a = "LINESTRING M (5 5 50)";
        check(&tester, a, b, 100.0, false);

        // A NaN distance is never reached
        check(&tester, a, b, f64::NAN, false);
    }

    #[rstest]
    fn udf_invoke_item_crs(#[values(WKB_GEOMETRY_ITEM_CRS.clone())] sedona_type: SedonaType) {
        let tester = tester(sedona_type.clone());
        tester.assert_return_type(DataType::Boolean);

        check(
            &tester,
            "LINESTRING M (0 0 0, 10 0 10)",
            "LINESTRING M (0 5 0, 10 5 10)",
            5.0,
            true,
        );
    }

    #[rstest]
    fn udf_arrays(#[values(WKB_GEOMETRY, WKB_VIEW_GEOMETRY)] sedona_type: SedonaType) {
        let tester = tester(sedona_type.clone());

        let a = create_array(
            &[
                Some("LINESTRING M (0 0 0, 10 0 10)"),
                Some("LINESTRING M (0 0 0, 10 0 10)"),
                None,
                Some("LINESTRING M (0 0 0, 10 0 10)"),
                Some("LINESTRING M (0 0 0, 10 0 10)"),
            ],
            &sedona_type,
        );
        let b = create_array(
            &[
                Some("LINESTRING M (0 5 0, 10 5 10)"),
                Some("LINESTRING M (0 5 0, 10 5 10)"),
                Some("LINESTRING M (0 5 0, 10 5 10)"),
                None,
                Some("LINESTRING M (0 5 0, 10 5 10)"),
            ],
            &sedona_type,
        );
        let distances: ArrayRef = Arc::new(Float64Array::from(vec![
            Some(5.0),
            Some(4.0),
            Some(5.0),
            Some(5.0),
            None,
        ]));
        let expected: ArrayRef = Arc::new(BooleanArray::from(vec![
            Some(true),
            Some(false),
            None,
            None,
            None,
        ]));
        assert_array_equal(
            &tester.invoke_arrays(vec![a, b, distances]).unwrap(),
            &expected,
        );

        // A scalar trajectory against an array of them
        let scalar = create_scalar(Some("LINESTRING M (0 0 0, 10 0 10)"), &sedona_type);
        let b = create_array(
            &[
                Some("LINESTRING M (0 5 0, 10 5 10)"),
                Some("LINESTRING M (0 1 20, 10 1 30)"),
            ],
            &sedona_type,
        );
        let expected: ArrayRef = Arc::new(BooleanArray::from(vec![Some(true), Some(false)]));
        let result = tester
            .invoke(vec![
                ColumnarValue::Scalar(scalar),
                ColumnarValue::Array(b),
                ColumnarValue::Scalar(ScalarValue::Float64(Some(5.0))),
            ])
            .unwrap();
        assert_array_equal(&result.to_array(2).unwrap(), &expected);
    }

    #[test]
    fn udf_errors() {
        let tester = tester(WKB_GEOMETRY);
        let valid = "LINESTRING M (0 0 0, 10 0 10)";

        let cases = [
            ("POINT M (0 0 1)", "must be a trajectory (a linestring"),
            ("LINESTRING (0 0, 1 1)", "has no M values"),
            ("LINESTRING Z (0 0 1, 1 1 2)", "has no M values"),
            (
                "MULTILINESTRING M ((0 0 1, 1 1 2), (3 3 4, 4 4 5))",
                "several parts",
            ),
            ("MULTILINESTRING M ((0 0 1, 1 1 2))", "several parts"),
            ("LINESTRING M EMPTY", "it is empty"),
            ("LINESTRING M (0 0 1, 1 1 1)", "strictly increasing"),
            ("LINESTRING M (0 0 2, 1 1 1)", "strictly increasing"),
            ("LINESTRING M (0 0 1, 1 1 3, 2 2 2)", "strictly increasing"),
        ];
        for (invalid, message) in cases {
            // The error is raised for either argument
            for (a, b) in [(invalid, valid), (valid, invalid)] {
                let err = tester.invoke_scalar_scalar_scalar(a, b, 1.0).unwrap_err();
                assert!(err.to_string().contains(message), "{a} / {b}: {err}");
            }
        }
    }

    #[test]
    fn nan_m_is_not_a_trajectory() {
        // WKT can't express NaN, so the WKB is written by hand: a 2-vertex LINESTRING M
        for m_values in [[f64::NAN, 2.0], [1.0, f64::NAN], [1.0, f64::INFINITY]] {
            let mut bytes = vec![0x01];
            bytes.extend(2002u32.to_le_bytes());
            bytes.extend(2u32.to_le_bytes());
            for (i, m) in m_values.iter().enumerate() {
                for value in [i as f64, 0.0, *m] {
                    bytes.extend(value.to_le_bytes());
                }
            }

            let wkb = wkb::reader::read_wkb(&bytes).unwrap();
            let err = Trajectory::default().fill(&wkb).unwrap_err();
            assert!(err.to_string().contains("strictly increasing"));
        }
    }
}
