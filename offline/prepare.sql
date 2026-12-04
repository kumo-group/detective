SET memory_limit = '8GB';
SET threads = 8;
SET temp_directory = './duckdb_tmp';

-- Host vertices
COPY (
    SELECT *
    FROM read_csv(
        'data/cc-main-2026-sep-oct-nov/host/vertices/*.txt.gz',
        delim = '\t',
        header = false,
        columns = {
            'id': 'UBIGINT',
            'rev_host': 'VARCHAR'
        }
    )
)
TO 'data/vertices.parquet'
(FORMAT PARQUET, COMPRESSION ZSTD);

-- Host edges
COPY (
    SELECT *
    FROM read_csv(
        'data/cc-main-2026-sep-oct-nov/host/edges/*.txt.gz',
        delim = '\t',
        header = false,
        columns = {
            'from_id': 'UBIGINT',
            'to_id': 'UBIGINT'
        }
    )
)
TO 'data/edges.parquet'
(FORMAT PARQUET, COMPRESSION ZSTD);
