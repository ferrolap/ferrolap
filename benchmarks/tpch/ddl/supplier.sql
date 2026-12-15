-- 自写建表语句。排序键取主键列，与仓库内 SF0.01 冒烟建表一致。
-- 省略 BUCKETS，分桶数使用引擎默认值（CPU 核数）。
CREATE TABLE supplier (
    s_suppkey BIGINT NOT NULL,
    s_name VARCHAR(25) NOT NULL,
    s_address VARCHAR(40) NOT NULL,
    s_nationkey BIGINT NOT NULL,
    s_phone VARCHAR(15) NOT NULL,
    s_acctbal DECIMAL(15, 2) NOT NULL,
    s_comment VARCHAR(101) NOT NULL
)
DUPLICATE KEY (s_suppkey)
DISTRIBUTED BY HASH (s_suppkey)
PROPERTIES ("orientation" = "column");
