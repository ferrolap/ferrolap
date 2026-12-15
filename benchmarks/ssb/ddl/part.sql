-- 自写 SSB 建表语句。运行时查询使用列名 p_brand，因此这里不用 p_brand1。
-- 排序键取主键列。省略 BUCKETS，分桶数使用引擎默认值（CPU 核数）。
CREATE TABLE part (
    p_partkey BIGINT NOT NULL,
    p_name VARCHAR(22) NOT NULL,
    p_mfgr VARCHAR(6) NOT NULL,
    p_category VARCHAR(7) NOT NULL,
    p_brand VARCHAR(9) NOT NULL,
    p_color VARCHAR(11) NOT NULL,
    p_type VARCHAR(25) NOT NULL,
    p_size INT NOT NULL,
    p_container VARCHAR(10) NOT NULL
)
DUPLICATE KEY (p_partkey)
DISTRIBUTED BY HASH (p_partkey)
PROPERTIES ("orientation" = "column");
