-- 自写建表语句。排序键取 ps_partkey，与仓库内 SF0.01 冒烟建表一致。
-- 省略 BUCKETS，分桶数使用引擎默认值（CPU 核数）。
CREATE TABLE partsupp (
    ps_partkey BIGINT NOT NULL,
    ps_suppkey BIGINT NOT NULL,
    ps_availqty INT NOT NULL,
    ps_supplycost DECIMAL(15, 2) NOT NULL,
    ps_comment VARCHAR(199) NOT NULL
)
DUPLICATE KEY (ps_partkey)
DISTRIBUTED BY HASH (ps_partkey)
PROPERTIES ("orientation" = "column");
