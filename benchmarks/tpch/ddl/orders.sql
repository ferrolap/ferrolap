-- 自写建表语句。排序键取主键列，与仓库内 SF0.01 冒烟建表一致。
-- 省略 BUCKETS，分桶数使用引擎默认值（CPU 核数）。
CREATE TABLE orders (
    o_orderkey BIGINT NOT NULL,
    o_custkey BIGINT NOT NULL,
    o_orderstatus VARCHAR(1) NOT NULL,
    o_totalprice DECIMAL(15, 2) NOT NULL,
    o_orderdate DATE NOT NULL,
    o_orderpriority VARCHAR(15) NOT NULL,
    o_clerk VARCHAR(15) NOT NULL,
    o_shippriority INT NOT NULL,
    o_comment VARCHAR(79) NOT NULL
)
DUPLICATE KEY (o_orderkey)
DISTRIBUTED BY HASH (o_orderkey)
PROPERTIES ("orientation" = "column");
