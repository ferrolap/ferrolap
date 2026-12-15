-- 自写建表语句。排序键取主键列，与仓库内 SF0.01 冒烟建表一致。
-- 省略 BUCKETS，分桶数使用引擎默认值（CPU 核数）。
CREATE TABLE nation (
    n_nationkey BIGINT NOT NULL,
    n_name VARCHAR(25) NOT NULL,
    n_regionkey BIGINT NOT NULL,
    n_comment VARCHAR(152) NOT NULL
)
DUPLICATE KEY (n_nationkey)
DISTRIBUTED BY HASH (n_nationkey)
PROPERTIES ("orientation" = "column");
