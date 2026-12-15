-- 自写 SSB 建表语句。表名 dates 与运行时查询一致。
-- 排序键取主键列。省略 BUCKETS，分桶数使用引擎默认值（CPU 核数）。
CREATE TABLE dates (
    d_datekey INT NOT NULL,
    d_date VARCHAR(18) NOT NULL,
    d_dayofweek VARCHAR(9) NOT NULL,
    d_month VARCHAR(9) NOT NULL,
    d_year INT NOT NULL,
    d_yearmonthnum INT NOT NULL,
    d_yearmonth VARCHAR(7) NOT NULL,
    d_daynuminweek INT NOT NULL,
    d_daynuminmonth INT NOT NULL,
    d_daynuminyear INT NOT NULL,
    d_monthnuminyear INT NOT NULL,
    d_weeknuminyear INT NOT NULL,
    d_sellingseason VARCHAR(12) NOT NULL,
    d_lastdayinweekfl INT NOT NULL,
    d_lastdayinmonthfl INT NOT NULL,
    d_holidayfl INT NOT NULL,
    d_weekdayfl INT NOT NULL
)
DUPLICATE KEY (d_datekey)
DISTRIBUTED BY HASH (d_datekey)
PROPERTIES ("orientation" = "column");
