-- 自写 SSB 建表语句。排序键取主键列。省略 BUCKETS，分桶数使用引擎默认值（CPU 核数）。
CREATE TABLE supplier (
    s_suppkey BIGINT NOT NULL,
    s_name VARCHAR(25) NOT NULL,
    s_address VARCHAR(25) NOT NULL,
    s_city VARCHAR(10) NOT NULL,
    s_nation VARCHAR(15) NOT NULL,
    s_region VARCHAR(12) NOT NULL,
    s_phone VARCHAR(15) NOT NULL
)
DUPLICATE KEY (s_suppkey)
DISTRIBUTED BY HASH (s_suppkey)
PROPERTIES ("orientation" = "column");
