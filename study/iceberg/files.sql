-- system.iceberg_files keeps one row per data file and snapshot.
SELECT snapshot_id, content, count() AS files, sum(record_count) AS rows,
       sum(file_size_in_bytes) AS data_bytes
FROM system.iceberg_files
WHERE database = 'tracedb' AND table = {table:String}
GROUP BY snapshot_id, content ORDER BY snapshot_id, content
