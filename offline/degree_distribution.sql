-- 总体分布
SELECT
    count(*) AS total_hosts,

    countif(in_degree = 0) AS zero_in_degree,
    countif(out_degree = 0) AS zero_out_degree,

    countif(in_degree > 0) AS has_in_degree,
    countif(out_degree > 0) AS has_out_degree,

    quantile_cont(in_degree, 0.50) AS in_p50,
    quantile_cont(in_degree, 0.90) AS in_p90,
    quantile_cont(in_degree, 0.99) AS in_p99,
    max(in_degree) AS in_max,

    quantile_cont(out_degree, 0.50) AS out_p50,
    quantile_cont(out_degree, 0.90) AS out_p90,
    quantile_cont(out_degree, 0.99) AS out_p99,
    max(out_degree) AS out_max
FROM host_statistics;

-- 高连接节点数量分布
SELECT
    CASE
        WHEN out_degree = 0 THEN '0'
        WHEN out_degree <= 10 THEN '1-10'
        WHEN out_degree <= 100 THEN '11-100'
        WHEN out_degree <= 1000 THEN '101-1000'
        WHEN out_degree <= 10000 THEN '1001-10000'
        WHEN out_degree <= 100000 THEN '10001-100000'
        ELSE '>100000'
    END AS degree_range,
    count(*) AS host_count
FROM host_statistics
GROUP BY 1
ORDER BY min(out_degree);

-- 入度分布
SELECT
    CASE
        WHEN in_degree = 0 THEN '0'
        WHEN in_degree <= 10 THEN '1-10'
        WHEN in_degree <= 100 THEN '11-100'
        WHEN in_degree <= 1000 THEN '101-1000'
        WHEN in_degree <= 10000 THEN '1001-10000'
        WHEN in_degree <= 100000 THEN '10001-100000'
        ELSE '>100000'
    END AS degree_range,
    count(*) AS host_count
FROM host_statistics
GROUP BY 1
ORDER BY min(in_degree);
