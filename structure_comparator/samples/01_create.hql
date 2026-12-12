-- Run once in an empty sample catalog.

CREATE DATABASE cred_port_lp;

CREATE DATABASE cred_port_lp_shadow;

CREATE TABLE cred_port_lp.t_xref_agr_prod (
  agr_cred_prod_id STRING,
  agr_prod_code STRING,
  agr_prod_name STRING,
  allowed_term_months ARRAY<INT>
)
STORED AS PARQUET;

CREATE TABLE cred_port_lp_shadow.t_xref_agr_prod (
  agr_cred_prod_id STRING,
  agr_prod_code STRING,
  agr_prod_name STRING,
  allowed_term_months ARRAY<STRING>
)
STORED AS PARQUET;

CREATE TABLE cred_port_lp.t_xref_oper_type (
  oper_type_id STRING,
  oper_type_code STRING,
  oper_type_name STRING
)
STORED AS PARQUET;

CREATE TABLE cred_port_lp_shadow.t_xref_oper_type (
  oper_type_id STRING,
  oper_type_code STRING,
  oper_type_name STRING
)
PARTITIONED BY (src_sys_id STRING)
STORED AS PARQUET;

CREATE TABLE cred_port_lp.t_agr_cred (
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
PARTITIONED BY (report_dt STRING, src_sys_id STRING)
STORED AS PARQUET;

CREATE TABLE cred_port_lp_shadow.t_agr_cred LIKE cred_port_lp.t_agr_cred;

CREATE TABLE cred_port_lp.t_agr_cred_acc (
  agr_cred_id STRING,
  acc_num STRING,
  acc_type_code STRING,
  acc_amt DECIMAL(18,4)
)
PARTITIONED BY (report_dt STRING, src_sys_id STRING)
STORED AS PARQUET;

CREATE TABLE cred_port_lp_shadow.t_agr_cred_acc (
  agr_cred_id STRING,
  acc_num STRING,
  acc_type_code STRING,
  acc_amt DECIMAL(18,4)
)
PARTITIONED BY (src_sys_id STRING, report_dt STRING)
STORED AS PARQUET;

CREATE TABLE cred_port_lp.t_fact_oper (
  agr_cred_id STRING,
  oper_id STRING,
  acc_type_code STRING,
  inc_flag INT,
  oper_type_id STRING,
  oper_dttm TIMESTAMP,
  oper_amt DECIMAL(18,4)
)
PARTITIONED BY (src_sys_id STRING)
STORED AS PARQUET;

CREATE TABLE cred_port_lp_shadow.t_fact_oper (
  agr_cred_id STRING,
  oper_id STRING,
  acc_type_code STRING,
  inc_flag BIGINT,
  oper_type_id STRING,
  oper_dttm TIMESTAMP,
  oper_amt DECIMAL(18,4)
)
PARTITIONED BY (src_sys_id STRING)
STORED AS PARQUET;

CREATE TABLE cred_port_lp.t_plan_oper (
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
PARTITIONED BY (src_sys_id STRING)
STORED AS PARQUET;

CREATE EXTERNAL TABLE cred_port_lp_shadow.t_plan_oper (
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
PARTITIONED BY (src_sys_id STRING)
STORED AS PARQUET
LOCATION '${hivevar:case_root}/t_plan_oper';

CREATE TABLE cred_port_lp.t_agr_cred_overdue (
  agr_cred_id STRING,
  agr_cred_ovr_type_code STRING,
  agr_cred_ovr_start_dt TIMESTAMP,
  agr_cred_ovr_end_dt TIMESTAMP
)
STORED AS PARQUET;

-- Omit the shadow overdue table to exercise the missing-table result.

CREATE TABLE cred_port_lp.t_agr_cred_restruct (
  agr_cred_id STRING,
  restruct_dt TIMESTAMP,
  restruct_default_flag INT,
  restruct_programm_code STRING,
  restruct_type_code STRING
)
PARTITIONED BY (src_sys_id STRING)
STORED AS PARQUET;

CREATE TABLE cred_port_lp_shadow.t_agr_cred_restruct (
  agr_cred_id STRING,
  restruct_dt TIMESTAMP,
  restruct_default_flag INT,
  restruct_type_code STRING,
  restruct_programm_code STRING
)
PARTITIONED BY (src_sys_id STRING)
STORED AS PARQUET;

CREATE TABLE cred_port_lp.t_agr_collat (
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
PARTITIONED BY (src_sys_id STRING)
STORED AS PARQUET;

CREATE TABLE cred_port_lp_shadow.t_agr_collat (
  agr_collat_id STRING,
  agr_collat_num STRING,
  agr_collat_sign_dt TIMESTAMP,
  agr_collat_open_dt TIMESTAMP,
  agr_collat_close_dt TIMESTAMP,
  counterparty_id STRING,
  agr_collat_type_code STRING,
  collat_offbal_amt DECIMAL(20,2),
  start_dt TIMESTAMP,
  end_dt TIMESTAMP
)
PARTITIONED BY (src_sys_id STRING)
STORED AS PARQUET;

CREATE TABLE cred_port_lp.t_agr_cred_x_agr_collat (
  agr_cred_id STRING,
  agr_collat_id STRING,
  alloc_collat_offbal_amt DECIMAL(18,4),
  start_dt TIMESTAMP,
  end_dt TIMESTAMP
)
PARTITIONED BY (src_sys_id STRING)
STORED AS PARQUET;

CREATE TABLE cred_port_lp_shadow.t_agr_cred_x_agr_collat (
  agr_cred_id STRING,
  agr_collat_id STRING,
  alloc_collat_offbal_amt DECIMAL(18,4),
  start_dt TIMESTAMP,
  end_dt TIMESTAMP,
  collat_offbal_amt DECIMAL(18,4)
)
PARTITIONED BY (src_sys_id STRING)
STORED AS PARQUET;
