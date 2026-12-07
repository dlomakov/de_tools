-- Create the schema comparison sample in an unused pair of demo databases.

CREATE DATABASE cred_port_lp_schema;

CREATE DATABASE cred_port_lp_shadow_schema;

CREATE TABLE cred_port_lp_schema.t_xref_agr_prod (
  agr_cred_prod_id STRING,
  agr_prod_code STRING,
  agr_prod_name STRING
)
STORED AS PARQUET;

CREATE TABLE cred_port_lp_shadow_schema.t_xref_agr_prod LIKE cred_port_lp_schema.t_xref_agr_prod;

CREATE TABLE cred_port_lp_schema.t_xref_oper_type (
  oper_type_id STRING,
  oper_type_code STRING,
  oper_type_name STRING
)
STORED AS PARQUET;

CREATE TABLE cred_port_lp_shadow_schema.t_xref_oper_type LIKE cred_port_lp_schema.t_xref_oper_type;

CREATE TABLE cred_port_lp_schema.t_agr_cred (
  agr_cred_id STRING,
  agr_cred_num STRING,
  agr_cred_sign_dt TIMESTAMP,
  agr_cred_open_dt TIMESTAMP,
  agr_cred_close_dt TIMESTAMP,
  agr_cred_expire_dt TIMESTAMP,
  agr_cred_rate DECIMAL(7,4),
  customer_id STRING,
  agr_cred_prod_id STRING,
  total_bal_amt DECIMAL(18,4),
  total_offbal_amt DECIMAL(18,4)
)
PARTITIONED BY (report_dt STRING)
STORED AS PARQUET;

CREATE TABLE cred_port_lp_shadow_schema.t_agr_cred (
  agr_cred_id STRING,
  agr_cred_num STRING,
  agr_cred_sign_dt TIMESTAMP,
  agr_cred_open_dt TIMESTAMP,
  agr_cred_close_dt TIMESTAMP,
  agr_cred_expire_dt TIMESTAMP,
  agr_cred_rate DECIMAL(7,4),
  customer_id STRING,
  agr_cred_prod_id STRING,
  total_bal_amt DECIMAL(18,4),
  total_offbal_amt DECIMAL(18,4)
)
PARTITIONED BY (snapshot_dt STRING)
STORED AS PARQUET;

CREATE TABLE cred_port_lp_schema.t_agr_cred_acc (
  agr_cred_id STRING,
  acc_num STRING,
  acc_type_code STRING,
  acc_amt DECIMAL(18,4)
)
PARTITIONED BY (report_dt STRING)
STORED AS PARQUET;

CREATE TABLE cred_port_lp_shadow_schema.t_agr_cred_acc (
  agr_cred_id STRING,
  acc_num STRING,
  acc_type_code STRING,
  acc_amt DECIMAL(20,2)
)
PARTITIONED BY (report_dt STRING)
STORED AS PARQUET;

CREATE TABLE cred_port_lp_schema.t_fact_oper (
  agr_cred_id STRING,
  oper_id STRING,
  acc_type_code STRING,
  inc_flag INT,
  oper_type_id STRING,
  oper_dttm TIMESTAMP,
  oper_amt DECIMAL(18,4)
)
STORED AS PARQUET;

CREATE TABLE cred_port_lp_shadow_schema.t_fact_oper (
  agr_cred_id STRING,
  oper_id STRING,
  acc_type_code STRING,
  inc_flag BIGINT,
  oper_type_id STRING,
  oper_dttm TIMESTAMP,
  oper_amt DECIMAL(18,4)
)
STORED AS PARQUET;

CREATE TABLE cred_port_lp_schema.t_plan_oper (
  agr_cred_id STRING,
  plan_oper_id STRING,
  acc_type_code STRING,
  inc_flag INT,
  oper_type_id STRING,
  plan_oper_dttm TIMESTAMP,
  plan_oper_amt DECIMAL(18,4),
  start_dt TIMESTAMP,
  end_dt TIMESTAMP
)
STORED AS PARQUET;

-- Populate through the BIGINT writer. The compared shadow table declares INT over the same files.

CREATE EXTERNAL TABLE cred_port_lp_shadow_schema.t_plan_oper_bigint_files (
  agr_cred_id STRING,
  plan_oper_id STRING,
  acc_type_code STRING,
  inc_flag BIGINT,
  oper_type_id STRING,
  plan_oper_dttm TIMESTAMP,
  plan_oper_amt DECIMAL(18,4),
  start_dt TIMESTAMP,
  end_dt TIMESTAMP
)
STORED AS PARQUET
LOCATION '${hivevar:case_root}/plan_oper';

CREATE EXTERNAL TABLE cred_port_lp_shadow_schema.t_plan_oper (
  agr_cred_id STRING,
  plan_oper_id STRING,
  acc_type_code STRING,
  inc_flag INT,
  oper_type_id STRING,
  plan_oper_dttm TIMESTAMP,
  plan_oper_amt DECIMAL(18,4),
  start_dt TIMESTAMP,
  end_dt TIMESTAMP
)
STORED AS PARQUET
LOCATION '${hivevar:case_root}/plan_oper';

CREATE TABLE cred_port_lp_schema.t_agr_cred_overdue (
  agr_cred_id STRING,
  agr_cred_ovr_type_code STRING,
  agr_cred_ovr_start_dt TIMESTAMP,
  agr_cred_ovr_end_dt TIMESTAMP
)
STORED AS PARQUET;

-- The missing shadow overdue table exercises the ERROR result.

CREATE TABLE cred_port_lp_schema.t_agr_cred_restruct (
  agr_cred_id STRING,
  restruct_dt TIMESTAMP,
  restruct_default_flag INT,
  restruct_programm_code STRING,
  restruct_type_code STRING
)
STORED AS PARQUET;

CREATE TABLE cred_port_lp_shadow_schema.t_agr_cred_restruct (
  agr_cred_id STRING,
  restruct_dt TIMESTAMP,
  restruct_default_flag INT,
  restruct_type_code STRING,
  restruct_programm_code STRING
)
STORED AS PARQUET;

CREATE TABLE cred_port_lp_schema.t_agr_collat (
  agr_collat_id STRING,
  agr_collat_num STRING,
  agr_collat_sign_dt TIMESTAMP,
  agr_collat_open_dt TIMESTAMP,
  agr_collat_close_dt TIMESTAMP,
  counterparty_id STRING,
  agr_collat_type_code STRING,
  collat_offbal_amt DECIMAL(18,4),
  start_dt TIMESTAMP,
  end_dt TIMESTAMP
)
STORED AS PARQUET;

CREATE TABLE cred_port_lp_shadow_schema.t_agr_collat LIKE cred_port_lp_schema.t_agr_collat;

CREATE TABLE cred_port_lp_schema.t_agr_cred_x_agr_collat (
  agr_cred_id STRING,
  agr_collat_id STRING,
  alloc_collat_offbal_amt DECIMAL(18,4),
  start_dt TIMESTAMP,
  end_dt TIMESTAMP
)
STORED AS PARQUET;

CREATE TABLE cred_port_lp_shadow_schema.t_agr_cred_x_agr_collat (
  agr_cred_id STRING,
  agr_collat_id STRING,
  alloc_collat_offbal_amt DECIMAL(18,4),
  start_dt TIMESTAMP,
  end_dt TIMESTAMP,
  collat_offbal_amt DECIMAL(18,4)
)
STORED AS PARQUET;

-- Isolate array element types using the posted operation fields.

CREATE TABLE cred_port_lp_schema.t_fact_oper_array (
  agr_cred_id STRING,
  oper_id STRING,
  acc_type_code STRING,
  inc_flag ARRAY<INT>,
  oper_type_id STRING,
  oper_dttm TIMESTAMP,
  oper_amt DECIMAL(18,4)
)
STORED AS PARQUET;

-- Isolate partition order using two existing account snapshot columns.

CREATE TABLE cred_port_lp_schema.t_agr_cred_acc_part_order (
  agr_cred_id STRING,
  acc_num STRING,
  acc_amt DECIMAL(18,4)
)
PARTITIONED BY (report_dt STRING, acc_type_code STRING)
STORED AS PARQUET;

-- Isolate array element types using the posted operation fields.

CREATE TABLE cred_port_lp_shadow_schema.t_fact_oper_array (
  agr_cred_id STRING,
  oper_id STRING,
  acc_type_code STRING,
  inc_flag ARRAY<STRING>,
  oper_type_id STRING,
  oper_dttm TIMESTAMP,
  oper_amt DECIMAL(18,4)
)
STORED AS PARQUET;

-- Isolate partition order using two existing account snapshot columns.

CREATE TABLE cred_port_lp_shadow_schema.t_agr_cred_acc_part_order (
  agr_cred_id STRING,
  acc_num STRING,
  acc_amt DECIMAL(18,4)
)
PARTITIONED BY (acc_type_code STRING, report_dt STRING)
STORED AS PARQUET;
