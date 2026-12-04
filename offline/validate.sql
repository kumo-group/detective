CREATE OR REPLACE VIEW vertices AS
SELECT * FROM read_parquet('data/vertices.parquet');

CREATE OR REPLACE VIEW edges AS
SELECT * FROM read_parquet('data/edges.parquet');

-- 基础规模
SELECT
    (SELECT count(*) FROM vertices) AS vertex_count,
    (SELECT count(*) FROM edges) AS edge_count;

-- ID 唯一性
SELECT
    count(*) AS duplicate_vertex_ids
FROM (
    SELECT id
    FROM vertices
    GROUP BY id
    HAVING count(*) > 1
);

-- 自环与重复边
SELECT
    count(*) FILTER (WHERE from_id = to_id) AS self_loops,
    count(*) - count(DISTINCT (from_id, to_id)) AS duplicate_edges
FROM edges;

-- 检查不存在的起点
SELECT count(*) AS missing_sources
FROM edges e
ANTI JOIN vertices v ON e.from_id = v.id;

-- 检查不存在的终点
SELECT count(*) AS missing_targets
FROM edges e
ANTI JOIN vertices v ON e.to_id = v.id;
