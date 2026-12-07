-- Use a fresh demo catalog. Set hivevar:case_root to a dedicated absolute path.

CREATE DATABASE cred_port_lp_schema_cases;

-- The first pair uses the two master loan snapshots.

-- 01. Matching schemas over different data.

-- 02. New data field on the account snapshot.

CREATE TABLE cred_port_lp_schema_cases.acc_extra (
  agr_cred_id STRING,
  acc_num STRING,
  acc_type_code STRING,
  acc_amt DECIMAL(18,4),
  source_system STRING
)
PARTITIONED BY (report_dt STRING)
STORED AS PARQUET;

INSERT INTO TABLE cred_port_lp_schema_cases.acc_extra PARTITION (report_dt='2026-12-06')
SELECT agr_cred_id, acc_num, acc_type_code, acc_amt, 'PLATFORM'
FROM cred_port_lp_shadow.t_agr_cred_acc WHERE report_dt='2026-12-06';

-- 03. Movement direction changes from INT to BIGINT.

CREATE EXTERNAL TABLE cred_port_lp_schema_cases.fact_bigint (
  agr_cred_id STRING,
  oper_id STRING,
  acc_type_code STRING,
  inc_flag BIGINT,
  oper_type_id STRING,
  oper_dttm TIMESTAMP,
  oper_amt DECIMAL(18,4)
)
STORED AS PARQUET
LOCATION '${hivevar:case_root}/fact_bigint';

INSERT INTO TABLE cred_port_lp_schema_cases.fact_bigint
SELECT agr_cred_id, oper_id, acc_type_code, CAST(inc_flag AS BIGINT), oper_type_id, oper_dttm, oper_amt
FROM cred_port_lp_shadow.t_fact_oper;

-- 04. Balance precision and scale change.

CREATE TABLE cred_port_lp_schema_cases.acc_decimal (
  agr_cred_id STRING,
  acc_num STRING,
  acc_type_code STRING,
  acc_amt DECIMAL(20,2)
)
PARTITIONED BY (report_dt STRING)
STORED AS PARQUET;

INSERT INTO TABLE cred_port_lp_schema_cases.acc_decimal PARTITION (report_dt='2026-12-06')
SELECT agr_cred_id, acc_num, acc_type_code, CAST(acc_amt AS DECIMAL(20,2))
FROM cred_port_lp_shadow.t_agr_cred_acc WHERE report_dt='2026-12-06';

-- 05. Restructuring type and program exchange positions.

CREATE TABLE cred_port_lp_schema_cases.restruct_order (
  agr_cred_id STRING,
  restruct_dt TIMESTAMP,
  restruct_default_flag INT,
  restruct_type_code STRING,
  restruct_programm_code STRING
)
STORED AS PARQUET;

INSERT INTO TABLE cred_port_lp_schema_cases.restruct_order
SELECT agr_cred_id, restruct_dt, restruct_default_flag, restruct_type_code, restruct_programm_code
FROM cred_port_lp_shadow.t_agr_cred_restruct;

-- 06. Synthetic array attribute changes element type.

CREATE TABLE cred_port_lp_schema_cases.rating_int (
  agr_cred_id STRING,
  rating_steps ARRAY<INT>
)
STORED AS PARQUET;

INSERT INTO TABLE cred_port_lp_schema_cases.rating_int SELECT '41000001', array(1, 2);

CREATE TABLE cred_port_lp_schema_cases.rating_string (
  agr_cred_id STRING,
  rating_steps ARRAY<STRING>
)
STORED AS PARQUET;

INSERT INTO TABLE cred_port_lp_schema_cases.rating_string SELECT '41000001', array('1', '2');

-- 07. Account snapshot partition is renamed.

CREATE TABLE cred_port_lp_schema_cases.acc_partition_key (
  agr_cred_id STRING,
  acc_num STRING,
  acc_type_code STRING,
  acc_amt DECIMAL(18,4)
)
PARTITIONED BY (snapshot_dt STRING)
STORED AS PARQUET;

INSERT INTO TABLE cred_port_lp_schema_cases.acc_partition_key PARTITION (snapshot_dt='2026-12-06')
SELECT agr_cred_id, acc_num, acc_type_code, acc_amt
FROM cred_port_lp_shadow.t_agr_cred_acc WHERE report_dt='2026-12-06';

-- 08. Same two partition columns in a different order.

CREATE TABLE cred_port_lp_schema_cases.acc_dt_first (
  agr_cred_id STRING,
  acc_num STRING,
  acc_type_code STRING,
  acc_amt DECIMAL(18,4)
)
PARTITIONED BY (report_dt STRING, portfolio_code STRING)
STORED AS PARQUET;

INSERT INTO TABLE cred_port_lp_schema_cases.acc_dt_first PARTITION (report_dt='2026-12-06', portfolio_code='SME')
SELECT agr_cred_id, acc_num, acc_type_code, acc_amt FROM cred_port_lp_shadow.t_agr_cred_acc WHERE report_dt='2026-12-06';

CREATE TABLE cred_port_lp_schema_cases.acc_portfolio_first (
  agr_cred_id STRING,
  acc_num STRING,
  acc_type_code STRING,
  acc_amt DECIMAL(18,4)
)
PARTITIONED BY (portfolio_code STRING, report_dt STRING)
STORED AS PARQUET;

INSERT INTO TABLE cred_port_lp_schema_cases.acc_portfolio_first PARTITION (portfolio_code='SME', report_dt='2026-12-06')
SELECT agr_cred_id, acc_num, acc_type_code, acc_amt FROM cred_port_lp_shadow.t_agr_cred_acc WHERE report_dt='2026-12-06';

-- 09. The catalog declares INT over the BIGINT files written by case 03.

CREATE EXTERNAL TABLE cred_port_lp_schema_cases.fact_physical (
  agr_cred_id STRING,
  oper_id STRING,
  acc_type_code STRING,
  inc_flag INT,
  oper_type_id STRING,
  oper_dttm TIMESTAMP,
  oper_amt DECIMAL(18,4)
)
STORED AS PARQUET
LOCATION '${hivevar:case_root}/fact_bigint';

-- 10. The missing table is intentional.
