ALTER TABLE tracedb.{table:Identifier} ADD INDEX payload_tokens payload
    TYPE text(tokenizer = 'splitByNonAlpha')
