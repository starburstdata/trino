-- #32328 join part: run on a 2-node cluster (a5_32328_two_node.sh); bucket 11 and 12 must land on different nodes
SET SESSION join_distribution_type = 'PARTITIONED';
SET SESSION enable_dynamic_filtering = false;
SET SESSION use_table_scan_node_partitioning = true;
SELECT count(*) AS pairs_bucketed FROM hive.a5_s32328.l l JOIN hive.a5_s32328.r r ON l.k = r.k;
SET SESSION use_table_scan_node_partitioning = false;
SELECT count(*) AS pairs_repartitioned FROM hive.a5_s32328.l l JOIN hive.a5_s32328.r r ON l.k = r.k;
