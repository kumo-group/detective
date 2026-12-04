CREATE OR REPLACE VIEW vertices AS
SELECT * FROM read_parquet('data/vertices.parquet');

CREATE OR REPLACE VIEW edges AS
SELECT * FROM read_parquet('data/edges.parquet');

-- 1. 每个节点的入度
CREATE OR REPLACE TABLE host_in_degree AS
SELECT
    to_id AS host_id,
    count(*) AS in_degree
FROM edges
GROUP BY to_id;

-- 2. 每个节点的出度
CREATE OR REPLACE TABLE host_out_degree AS
SELECT
    from_id AS host_id,
    count(*) AS out_degree
FROM edges
GROUP BY from_id;

-- 3. 合并节点统计
CREATE OR REPLACE TABLE host_statistics AS
SELECT
    v.id AS host_id,
    v.rev_host,
    coalesce(i.in_degree, 0) AS in_degree,
    coalesce(o.out_degree, 0) AS out_degree
FROM vertices v
LEFT JOIN host_in_degree i ON v.id = i.host_id
LEFT JOIN host_out_degree o ON v.id = o.host_id;

-- 4. 输出入度 Top 100
SELECT *
FROM host_statistics
ORDER BY in_degree DESC
LIMIT 100;

-- 5. 输出出度 Top 100
SELECT *
FROM host_statistics
ORDER BY out_degree DESC
LIMIT 100;
