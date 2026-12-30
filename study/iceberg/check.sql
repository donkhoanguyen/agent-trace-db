-- One line per table. Both checksums cover every stored field of every row.
-- status_code is the only field whose number type differs between the formats.
SELECT count(), uniqExact(trace_id), sum(cityHash64(row)), groupBitXor(sipHash64(row))
FROM (SELECT tuple(* REPLACE (toInt32(status_code) AS status_code)) AS row, trace_id
      FROM tracedb.{table:Identifier})
