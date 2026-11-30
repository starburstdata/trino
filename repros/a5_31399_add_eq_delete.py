# Adds one Iceberg equality delete file to an existing table, the way a Java writer would (full column stats).
# usage: add_eq_delete.py <metadata_location> <json spec>
#   spec = {"delete_columns": [...], "equality_columns": [...], "rows": [{col: value}, ...]}
import json
import sys
import uuid
from datetime import datetime

import pyarrow as pa
import pyarrow.parquet as pq
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.io.pyarrow import compute_statistics_plan, data_file_statistics_from_parquet_metadata, parquet_path_to_id_mapping, schema_to_pyarrow
from pyiceberg.manifest import DataFile, DataFileContent, FileFormat, ManifestContent, ManifestEntry, ManifestEntryStatus, ManifestWriterV2, write_manifest_list
from pyiceberg.table.snapshots import Operation, Snapshot, Summary
from pyiceberg.table.update import AddSnapshotUpdate, AssertRefSnapshotId, SetSnapshotRefUpdate
from pyiceberg.types import TimestampType
from pyiceberg.typedef import Record


# pyiceberg 0.9.1 declares equality_ids as list<long>; the Iceberg spec (and the Java reader) require list<int>
import pyiceberg.manifest as _manifest
from pyiceberg.types import IntegerType, ListType, NestedField, StructType
_manifest.DATA_FILE_TYPE[2] = StructType(*[
    NestedField(field_id=135, name="equality_ids", field_type=ListType(element_id=136, element_type=IntegerType(), element_required=True), required=False)
    if f.field_id == 135 else f
    for f in _manifest.DATA_FILE_TYPE[2].fields])


class DeleteManifestWriterV2(ManifestWriterV2):
    def content(self):
        return ManifestContent.DELETES

    @property
    def _meta(self):
        return {**super()._meta, "content": "deletes"}


metadata_location, spec = sys.argv[1], json.loads(sys.argv[2])
catalog = SqlCatalog("a5", uri="sqlite:////tmp/a5_catalog.db", warehouse="file:///data/a5_ice")
catalog.create_namespace_if_not_exists("a5")
table = catalog.register_table(("a5", "t_" + uuid.uuid4().hex[:8]), metadata_location)
schema = table.schema()
delete_schema = schema.select(*spec["delete_columns"])
equality_ids = [schema.find_field(c).field_id for c in spec["equality_columns"]]

arrow_schema = schema_to_pyarrow(delete_schema)
rows = []
for r in spec["rows"]:
    row = {}
    for f in delete_schema.fields:
        v = r.get(f.name)
        row[f.name] = datetime.fromisoformat(v) if (v is not None and isinstance(f.field_type, TimestampType)) else v
    rows.append(row)
arrow_table = pa.Table.from_pylist(rows, schema=arrow_schema)

path = f"{table.location()}/data/a5-eq-delete-{uuid.uuid4()}.parquet"
with table.io.new_output(path).create() as out:
    with pq.ParquetWriter(out, schema=arrow_schema) as writer:
        writer.write_table(arrow_table)
local_path = path.removeprefix("file://")
parquet_metadata = pq.read_metadata(local_path)
stats = data_file_statistics_from_parquet_metadata(
    parquet_metadata=parquet_metadata,
    stats_columns=compute_statistics_plan(delete_schema, table.metadata.properties),
    parquet_column_mapping=parquet_path_to_id_mapping(delete_schema))
delete_file = DataFile(
    content=DataFileContent.EQUALITY_DELETES,
    file_path=path,
    file_format=FileFormat.PARQUET,
    partition=Record(),
    file_size_in_bytes=len(table.io.new_input(path)),
    sort_order_id=None,
    spec_id=table.metadata.default_spec_id,
    equality_ids=equality_ids,
    key_metadata=None,
    **stats.to_serialized_dict())

parent = table.current_snapshot()
snapshot_id = table.metadata.new_snapshot_id()
sequence_number = table.metadata.next_sequence_number()
manifest_path = f"{table.location()}/metadata/a5-{uuid.uuid4()}-m0.avro"
with DeleteManifestWriterV2(table.spec(), schema, table.io.new_output(manifest_path), snapshot_id) as writer:
    writer.add(ManifestEntry(status=ManifestEntryStatus.ADDED, snapshot_id=snapshot_id, sequence_number=None, file_sequence_number=None, data_file=delete_file))
delete_manifest = writer.to_manifest_file()

manifest_list_path = f"{table.location()}/metadata/snap-{snapshot_id}-1-{uuid.uuid4()}.avro"
with write_manifest_list(format_version=2, output_file=table.io.new_output(manifest_list_path), snapshot_id=snapshot_id,
                         parent_snapshot_id=parent.snapshot_id, sequence_number=sequence_number) as list_writer:
    list_writer.add_manifests(parent.manifests(table.io) + [delete_manifest])

totals = {k: v for k, v in parent.summary.additional_properties.items() if k.startswith("total-")}
n = arrow_table.num_rows
totals["total-delete-files"] = str(int(totals.get("total-delete-files", "0")) + 1)
totals["total-equality-deletes"] = str(int(totals.get("total-equality-deletes", "0")) + n)
totals["total-files-size"] = str(int(totals.get("total-files-size", "0")) + delete_file.file_size_in_bytes)
summary = Summary(Operation.DELETE, **{"added-delete-files": "1", "added-equality-delete-files": "1", "added-equality-deletes": str(n), **totals})
snapshot = Snapshot(snapshot_id=snapshot_id, parent_snapshot_id=parent.snapshot_id, sequence_number=sequence_number,
                    manifest_list=manifest_list_path, summary=summary, schema_id=table.metadata.current_schema_id)
tx = table.transaction()
tx._apply(
    (AddSnapshotUpdate(snapshot=snapshot), SetSnapshotRefUpdate(snapshot_id=snapshot_id, parent_snapshot_id=parent.snapshot_id, ref_name="main", type="branch")),
    (AssertRefSnapshotId(snapshot_id=parent.snapshot_id, ref="main"),))
tx.commit_transaction()
table = table.refresh()
print("DELETE_FILE_STATS", {"null_value_counts": delete_file.null_value_counts, "lower_bounds_ids": sorted(delete_file.lower_bounds)}, file=sys.stderr)
print(table.metadata_location)
