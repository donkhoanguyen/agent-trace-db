"""Compare run and model order on the first SWE-agent file."""
from queries import cohort
from run import measure, query

TABLES = {'run': 'swe_run', 'model': 'swe_model'}


def cases(tables=TABLES):
    sql = """SELECT * FROM tracedb.{table:Identifier}
             WHERE run_id={id:UInt64} ORDER BY step"""
    runs = cohort(query, tables['run'], 'run_id', 3)
    for i, (key, count, bucket) in enumerate(runs):
        yield 'attempt', bucket, i, int(count), {
            label: (sql, dict(table=table, id=key), [])
            for label, table in tables.items()
        }

    # Test all models. Their share of the rows varies from 2% to 88%.
    models = query('SELECT DISTINCT model FROM tracedb.{table:Identifier} ORDER BY model',
                   table=tables['run']).splitlines()
    sql = """SELECT role, count(), uniqExact(run_id), sum(length(message))
             FROM tracedb.{table:Identifier} WHERE model={model:String}
             GROUP BY role ORDER BY role"""
    for i, model in enumerate(models):
        yield 'by_model', model, i, None, {
            label: (sql, dict(table=table, model=model), [])
            for label, table in tables.items()
        }


if __name__ == '__main__':
    measure(cases())
