-- 自写建表语句。排序键取主键列，与仓库内 SF0.01 冒烟建表一致。
-- 省略 BUCKETS，分桶数使用引擎默认值（CPU 核数）。
CREATE TABLE region (
    r_regionkey BIGINT NOT NULL,
    r_name VARCHAR(25) NOT NULL,
    r_comment VARCHAR(152) NOT NULL
)
DUPLICATE KEY (r_regionkey)
DISTRIBUTED BY HASH (r_regionkey)
PROPERTIES ("orientation" = "column");
