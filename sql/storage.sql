-- Only count live parts. Old parts may remain on disk briefly after a merge.
SELECT table, count() AS parts, sum(rows) AS spans, sum(bytes_on_disk) AS disk_bytes,
       sum(data_compressed_bytes) AS compressed_column_bytes,
       sum(secondary_indices_compressed_bytes) AS compressed_index_bytes,
       sum(data_uncompressed_bytes) AS logical_column_bytes
FROM system.parts
WHERE database = 'tracedb' AND active
GROUP BY table
ORDER BY table
FORMAT TSVWithNames
