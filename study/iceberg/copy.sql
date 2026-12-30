-- Sort first so that each file covers its own range. tables.py holds the settings.
INSERT INTO tracedb.{table:Identifier}
SELECT * FROM tracedb.{source:Identifier}
ORDER BY {k1:Identifier}, {k2:Identifier}, {k3:Identifier}
