-- Run with Beeline and supply hivevar:fixture_root (a dedicated HDFS directory).
-- Re-running overwrites only the example data at the same fixture locations.
CREATE DATABASE IF NOT EXISTS schema_cmp_demo;
USE schema_cmp_demo;

-- 01. Two independently written tables with equal schemas.
CREATE EXTERNAL TABLE IF NOT EXISTS prod_stage (loan_id BIGINT, risk_stage INT)
STORED AS PARQUET LOCATION '${hivevar:fixture_root}/prod_stage';
INSERT OVERWRITE TABLE prod_stage SELECT CAST(1001 AS BIGINT), 1;

CREATE EXTERNAL TABLE IF NOT EXISTS shadow_match (loan_id BIGINT, risk_stage INT)
STORED AS PARQUET LOCATION '${hivevar:fixture_root}/shadow_match';
INSERT OVERWRITE TABLE shadow_match SELECT CAST(2002 AS BIGINT), 2;

-- 02. An additional field in shadow.
CREATE EXTERNAL TABLE IF NOT EXISTS shadow_extra (loan_id BIGINT, risk_stage INT, source_system STRING)
STORED AS PARQUET LOCATION '${hivevar:fixture_root}/shadow_extra';
INSERT OVERWRITE TABLE shadow_extra SELECT CAST(1001 AS BIGINT), 1, 'lending';

-- 03. INT versus BIGINT.
CREATE EXTERNAL TABLE IF NOT EXISTS shadow_bigint (loan_id BIGINT, risk_stage BIGINT)
STORED AS PARQUET LOCATION '${hivevar:fixture_root}/shadow_bigint';
INSERT OVERWRITE TABLE shadow_bigint SELECT CAST(1001 AS BIGINT), CAST(1 AS BIGINT);

-- 04. Decimal precision and scale.
CREATE EXTERNAL TABLE IF NOT EXISTS prod_decimal (amount DECIMAL(18,2))
STORED AS PARQUET LOCATION '${hivevar:fixture_root}/prod_decimal';
INSERT OVERWRITE TABLE prod_decimal SELECT CAST(19.95 AS DECIMAL(18,2));
CREATE EXTERNAL TABLE IF NOT EXISTS shadow_decimal (amount DECIMAL(20,4))
STORED AS PARQUET LOCATION '${hivevar:fixture_root}/shadow_decimal';
INSERT OVERWRITE TABLE shadow_decimal SELECT CAST(19.9500 AS DECIMAL(20,4));

-- 05. Identical fields in a different order.
CREATE EXTERNAL TABLE IF NOT EXISTS shadow_order (risk_stage INT, loan_id BIGINT)
STORED AS PARQUET LOCATION '${hivevar:fixture_root}/shadow_order';
INSERT OVERWRITE TABLE shadow_order SELECT 1, CAST(1001 AS BIGINT);

-- 06. Array element type.
CREATE EXTERNAL TABLE IF NOT EXISTS prod_array (stages ARRAY<INT>)
STORED AS PARQUET LOCATION '${hivevar:fixture_root}/prod_array';
INSERT OVERWRITE TABLE prod_array SELECT array(1, 2);
CREATE EXTERNAL TABLE IF NOT EXISTS shadow_array (stages ARRAY<STRING>)
STORED AS PARQUET LOCATION '${hivevar:fixture_root}/shadow_array';
INSERT OVERWRITE TABLE shadow_array SELECT array('1', '2');

-- 07. Partition key membership. Data files contain only loan_id.
CREATE EXTERNAL TABLE IF NOT EXISTS prod_part (loan_id BIGINT)
PARTITIONED BY (snapshot_dt STRING, region STRING)
STORED AS PARQUET LOCATION '${hivevar:fixture_root}/prod_part';
INSERT OVERWRITE TABLE prod_part PARTITION (snapshot_dt='2026-01-31', region='AE')
SELECT CAST(1001 AS BIGINT);

CREATE EXTERNAL TABLE IF NOT EXISTS shadow_part_key (loan_id BIGINT)
PARTITIONED BY (snapshot_dt STRING, country STRING)
STORED AS PARQUET LOCATION '${hivevar:fixture_root}/shadow_part_key';
INSERT OVERWRITE TABLE shadow_part_key PARTITION (snapshot_dt='2026-01-31', country='AE')
SELECT CAST(1001 AS BIGINT);

-- 08. Identical partition keys in a different order.
CREATE EXTERNAL TABLE IF NOT EXISTS shadow_part_order (loan_id BIGINT)
PARTITIONED BY (region STRING, snapshot_dt STRING)
STORED AS PARQUET LOCATION '${hivevar:fixture_root}/shadow_part_order';
INSERT OVERWRITE TABLE shadow_part_order PARTITION (region='AE', snapshot_dt='2026-01-31')
SELECT CAST(1001 AS BIGINT);

-- 09. Reuse the BIGINT files written in case 03. Register an INT catalog
-- declaration over that directory. Only the Parquet check should fail against prod_stage.
CREATE EXTERNAL TABLE IF NOT EXISTS shadow_physical (loan_id BIGINT, risk_stage INT)
STORED AS PARQUET LOCATION '${hivevar:fixture_root}/shadow_bigint';

-- 10. The missing-table case intentionally has no CREATE for shadow_missing.
-- Optional permission-denied variant: the README explains how to run it as a different user.
CREATE EXTERNAL TABLE IF NOT EXISTS shadow_restricted (loan_id BIGINT, risk_stage INT)
STORED AS PARQUET LOCATION '${hivevar:fixture_root}/shadow_restricted';
INSERT OVERWRITE TABLE shadow_restricted SELECT CAST(1001 AS BIGINT), 1;
