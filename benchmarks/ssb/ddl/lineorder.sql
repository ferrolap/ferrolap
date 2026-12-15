-- 自写 SSB 建表语句。
-- lo_orderdate、lo_commitdate 使用 YYYYMMDD 整数，以便与 dates.d_datekey 等值连接。
-- 排序键为复合主键的前缀列。省略 BUCKETS，分桶数使用引擎默认值（CPU 核数）。
CREATE TABLE lineorder (
    lo_orderkey BIGINT NOT NULL,
    lo_linenumber INT NOT NULL,
    lo_custkey BIGINT NOT NULL,
    lo_partkey BIGINT NOT NULL,
    lo_suppkey BIGINT NOT NULL,
    lo_orderdate INT NOT NULL,
    lo_orderpriority VARCHAR(15) NOT NULL,
    lo_shippriority INT NOT NULL,
    lo_quantity BIGINT NOT NULL,
    lo_extendedprice DECIMAL(15, 2) NOT NULL,
    lo_ordtotalprice DECIMAL(15, 2) NOT NULL,
    lo_discount INT NOT NULL,
    lo_revenue DECIMAL(15, 2) NOT NULL,
    lo_supplycost DECIMAL(15, 2) NOT NULL,
    lo_tax INT NOT NULL,
    lo_commitdate INT NOT NULL,
    lo_shipmode VARCHAR(10) NOT NULL
)
DUPLICATE KEY (lo_orderkey, lo_linenumber)
DISTRIBUTED BY HASH (lo_orderkey)
PROPERTIES ("orientation" = "column");
