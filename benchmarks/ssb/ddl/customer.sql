-- 自写 SSB 建表语句。排序键取主键列。省略 BUCKETS，分桶数使用引擎默认值（CPU 核数）。
CREATE TABLE customer (
    c_custkey BIGINT NOT NULL,
    c_name VARCHAR(25) NOT NULL,
    c_address VARCHAR(25) NOT NULL,
    c_city VARCHAR(10) NOT NULL,
    c_nation VARCHAR(15) NOT NULL,
    c_region VARCHAR(12) NOT NULL,
    c_phone VARCHAR(15) NOT NULL,
    c_mktsegment VARCHAR(10) NOT NULL
)
DUPLICATE KEY (c_custkey)
DISTRIBUTED BY HASH (c_custkey)
PROPERTIES ("orientation" = "column");
