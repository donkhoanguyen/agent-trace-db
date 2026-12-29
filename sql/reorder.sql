INSERT INTO tracedb.{table:Identifier}
SELECT * FROM tracedb.{source:Identifier}
SETTINGS max_threads = 2, max_insert_threads = 1, max_block_size = 256,
         min_insert_block_size_bytes = 67108864, min_insert_block_size_rows = 0
