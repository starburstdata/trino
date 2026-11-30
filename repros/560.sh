#!/usr/bin/env bash
. "$(cd "$(dirname "$0")" && pwd)/../env/defaults.sh"
# #560: array/map functions should compare elements with IS [NOT] DISTINCT FROM semantics.
# Indeterminate elements used: ROW with a NULL field, ARRAY with a NULL element, NULL, NaN.
run() { echo ">> $1"; docker exec "$TRINO_CONTAINER" trino --output-format=ALIGNED --execute "$1" 2>&1 | grep -vE '^\s*$|^-+|^\(1 row\)'; }
# Set-based functions (formerly TypedSet, now BlockSet with IDENTICAL): expect one element / empty except
run "SELECT array_distinct(ARRAY[ROW(1, NULL), ROW(1, NULL)]) AS d_row, array_distinct(ARRAY[ARRAY[NULL], ARRAY[NULL]]) AS d_arr, array_distinct(ARRAY[nan(), nan()]) AS d_nan, array_distinct(ARRAY[NULL, NULL]) AS d_null"
run "SELECT array_union(ARRAY[ROW(1, NULL)], ARRAY[ROW(1, NULL)]) AS u_row, array_union(ARRAY[nan()], ARRAY[nan()]) AS u_nan, array_except(ARRAY[ROW(1, NULL)], ARRAY[ROW(1, NULL)]) AS e_row, array_except(ARRAY[nan()], ARRAY[nan()]) AS e_nan, array_intersect(ARRAY[ROW(1, NULL)], ARRAY[ROW(1, NULL)]) AS i_row, array_intersect(ARRAY[nan()], ARRAY[nan()]) AS i_nan"
run "SELECT arrays_overlap(ARRAY[ROW(1, NULL)], ARRAY[ROW(1, NULL)]) AS o_row, arrays_overlap(ARRAY[nan()], ARRAY[nan()]) AS o_nan, arrays_overlap(ARRAY[1, NULL], ARRAY[NULL]) AS o_null_documented"
# Map functions: NaN keys collapse (identical), indeterminate keys are rejected by map construction
run "SELECT map_concat(MAP(ARRAY[nan()], ARRAY[1]), MAP(ARRAY[nan()], ARRAY[2])) AS map_concat_nan, multimap_from_entries(ARRAY[ROW(nan(), 1), ROW(nan(), 2)]) AS mm_entries_nan"
run "SELECT map_from_entries(ARRAY[ROW(nan(), 1), ROW(nan(), 2)])"
run "SELECT multimap_agg(k, v) AS mm_agg_nan FROM (VALUES (nan(), 1), (nan(), 2)) t(k, v)"
run "SELECT CAST(MAP(ARRAY[1.1e0, 1.2e0], ARRAY[1, 2]) AS map(integer, integer))"
# Search functions (equality semantics by design, consistent with '='): error for indeterminate, NaN not found
run "SELECT contains(ARRAY[nan()], nan()) AS contains_nan, array_position(ARRAY[1e0, nan()], nan()) AS pos_nan, nan() = nan() AS nan_eq, nan() IN (nan()) AS nan_in"
run "SELECT array_position(ARRAY[ROW(1, NULL)], ROW(1, NULL))"
run "SELECT contains(ARRAY[ROW(1, NULL)], ROW(1, NULL))"
