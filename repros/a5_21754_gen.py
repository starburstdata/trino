# Parquet files with page indexes where, in row group 1, the page indexes of two filtered columns select disjoint
# row ranges (column A ascending, column B descending), so the whole row group is eliminated; row group 2 matches fully.
# Pre-436 readers stopped at the eliminated row group and lost the rest of the split (#20267).
import pyarrow as pa, pyarrow.parquet as pq

def write(path, a, b, n, **kw):
    pq.write_table(pa.table({"xmin": a, "ymin": b}), path, row_group_size=n, write_page_index=True, use_dictionary=False, compression="none", **kw)

n = 1 << 20  # ~4 PLAIN pages of 1MB per column chunk
write("/out/flat/data.parquet", pa.array([float(i) for i in range(n)] + [50.0] * n, pa.float32()),
      pa.array([float(n - 1 - i) for i in range(n)] + [50.0] * n, pa.float32()), n)
write("/out/ints/data.parquet", pa.array(list(range(n)) + [50] * n, pa.int64()),
      pa.array([n - 1 - i for i in range(n)] + [50] * n, pa.int64()), n)

m = 1000  # struct variant mirroring the issue's bbox.xmin/bbox.ymin, 10 pages per column chunk
bbox = pa.StructArray.from_arrays([pa.array([float(i) for i in range(m)] + [50.0] * m, pa.float32()),
                                   pa.array([float(m - 1 - i) for i in range(m)] + [50.0] * m, pa.float32())], names=["xmin", "ymin"])
pq.write_table(pa.table({"id": pa.array(range(2 * m), pa.int64()), "bbox": bbox}), "/out/t/data.parquet", row_group_size=m,
               write_page_index=True, use_dictionary=False, data_page_size=1, write_batch_size=100, compression="none")
