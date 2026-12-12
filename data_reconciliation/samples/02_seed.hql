-- Load each statement once after 01_create.hql. Amounts and identifiers are synthetic.

INSERT INTO TABLE cred_port_lp.t_xref_agr_prod
SELECT agr_cred_prod_id,
       agr_prod_code,
       agr_prod_name,
       CASE WHEN agr_prod_code = 'TERM_LOAN' THEN array(12, 24, 36) ELSE array(12, 24) END AS allowed_term_months
FROM (
  SELECT stack(2,
    '14253645', 'TERM_LOAN', 'Term loan',
    '14253646', 'CREDIT_LINE', 'Revolving credit line'
  ) AS (agr_cred_prod_id, agr_prod_code, agr_prod_name)
) seed;

INSERT INTO TABLE cred_port_lp_shadow.t_xref_agr_prod
SELECT agr_cred_prod_id,
       agr_prod_code,
       agr_prod_name,
       CASE WHEN agr_prod_code = 'TERM_LOAN' THEN array(12, 24, 36) ELSE array(12, 24) END AS allowed_term_months
FROM (
  SELECT stack(2,
    '4f0cf0d1-1b17-4cb0-a121-000000000001', 'TERM_LOAN', 'term loan',
    '4f0cf0d1-1b17-4cb0-a121-000000000002', 'CREDIT_LINE', 'revolving credit line'
  ) AS (agr_cred_prod_id, agr_prod_code, agr_prod_name)
) seed;

INSERT INTO TABLE cred_port_lp.t_xref_oper_type
SELECT oper_type_id,
       oper_type_code,
       oper_type_name
FROM (
  SELECT stack(4,
    '24560001', 'DRAW', 'Drawdown',
    '24560002', 'REPAY', 'Repayment',
    '24560003', 'TRANSFER_OVERDUE', 'Transfer to overdue',
    '24560004', 'LIMIT_CHANGE', 'Limit change'
  ) AS (oper_type_id, oper_type_code, oper_type_name)
) seed;

INSERT INTO TABLE cred_port_lp_shadow.t_xref_oper_type
SELECT oper_type_id,
       oper_type_code,
       oper_type_name
FROM (
  SELECT stack(4,
    'd127cc74-214b-4a2d-b410-000000000001', 'DRAW', 'drawdown',
    'd127cc74-214b-4a2d-b410-000000000002', 'REPAY', 'repayment',
    'd127cc74-214b-4a2d-b410-000000000003', 'TRANSFER_OVERDUE', 'transfer to overdue',
    'd127cc74-214b-4a2d-b410-000000000004', 'LIMIT_CHANGE', 'limit change'
  ) AS (oper_type_id, oper_type_code, oper_type_name)
) seed;

INSERT INTO TABLE cred_port_lp.t_agr_cred PARTITION (report_dt='2026-12-06', src_sys_id='1')
SELECT agr_cred_id,
       agr_cred_num,
       CAST(agr_cred_sign_dt AS TIMESTAMP) AS agr_cred_sign_dt,
       CAST(agr_cred_open_dt AS TIMESTAMP) AS agr_cred_open_dt,
       CAST(agr_cred_close_dt AS TIMESTAMP) AS agr_cred_close_dt,
       CAST(agr_cred_expire_dt AS TIMESTAMP) AS agr_cred_expire_dt,
       CAST(agr_cred_rate AS DECIMAL(7,4)) AS agr_cred_rate,
       customer_id,
       agr_cred_prod_id,
       CAST(total_bal_amt AS DECIMAL(18,4)) AS total_bal_amt,
       CAST(total_offbal_amt AS DECIMAL(18,4)) AS total_offbal_amt
FROM (
  SELECT stack(6,
    '41000001', 'CL-2025-0001', '2025-01-02 00:00:00', '2025-01-03 00:00:00', CAST(NULL AS STRING), '2028-12-31 00:00:00', '10.5000', '71000001', '14253645', '1000.0000', '0.0000',
    '41000002', 'CL-2025-0002', '2025-01-02 00:00:00', '2025-01-03 00:00:00', CAST(NULL AS STRING), '2028-12-31 00:00:00', '12.7500', '71000002', '14253646', '2000.0000', '500.0000',
    '41000003', 'CL-2025-0003', '2025-01-02 00:00:00', '2025-01-03 00:00:00', CAST(NULL AS STRING), '2028-12-31 00:00:00', '10.5000', '71000003', '14253645', '300.0000', '0.0000',
    '41000004', 'CL-2025-0004', '2025-01-02 00:00:00', '2025-01-03 00:00:00', CAST(NULL AS STRING), '2028-12-31 00:00:00', '10.5000', '71000004', '14253645', '400.0000', '0.0000',
    '41000005', 'CL-2025-0005', '2025-01-02 00:00:00', '2025-01-03 00:00:00', '2026-11-30 00:00:00', '2026-11-30 00:00:00', '10.5000', '71000005', '14253645', '0.0000', '0.0000',
    '41000006', 'CL-2025-0006', '2025-01-02 00:00:00', '2025-01-03 00:00:00', CAST(NULL AS STRING), '2028-12-31 00:00:00', '10.5000', '71000006', '14253645', '600.0000', '0.0000'
  ) AS (agr_cred_id, agr_cred_num, agr_cred_sign_dt, agr_cred_open_dt, agr_cred_close_dt, agr_cred_expire_dt, agr_cred_rate, customer_id, agr_cred_prod_id, total_bal_amt, total_offbal_amt)
) seed;

INSERT INTO TABLE cred_port_lp_shadow.t_agr_cred PARTITION (report_dt='2026-12-06', src_sys_id='2')
SELECT agr_cred_id,
       agr_cred_num,
       CAST(agr_cred_sign_dt AS TIMESTAMP) AS agr_cred_sign_dt,
       CAST(agr_cred_open_dt AS TIMESTAMP) AS agr_cred_open_dt,
       CAST(agr_cred_close_dt AS TIMESTAMP) AS agr_cred_close_dt,
       CAST(agr_cred_expire_dt AS TIMESTAMP) AS agr_cred_expire_dt,
       CAST(agr_cred_rate AS DECIMAL(7,4)) AS agr_cred_rate,
       customer_id,
       agr_cred_prod_id,
       CAST(total_bal_amt AS DECIMAL(18,4)) AS total_bal_amt,
       CAST(total_offbal_amt AS DECIMAL(18,4)) AS total_offbal_amt
FROM (
  SELECT stack(6,
    '41000001', 'CL-2025-0001', '2025-01-02 00:00:00', '2025-01-03 00:00:00', CAST(NULL AS STRING), '2028-12-31 00:00:00', '10.5000', '71000001', '4f0cf0d1-1b17-4cb0-a121-000000000001', '1000.1000', '0.0000',
    '41000002', 'CL-2025-0002', '2025-01-02 00:00:00', '2025-01-03 00:00:00', CAST(NULL AS STRING), '2028-12-31 00:00:00', '12.7500', '71000002', '4f0cf0d1-1b17-4cb0-a121-000000000002', '2000.0100', '500.0000',
    '41000003', 'CL-2025-0003', '2025-01-02 00:00:00', '2025-01-03 00:00:00', CAST(NULL AS STRING), '2028-12-31 00:00:00', '10.5000', '71000003', '4f0cf0d1-1b17-4cb0-a121-000000000001', '300.0010', '0.0000',
    '41000004', 'CL-2025-0004', '2025-01-02 00:00:00', '2025-01-03 00:00:00', CAST(NULL AS STRING), '2028-12-31 00:00:00', '10.5000', '71000004', '4f0cf0d1-1b17-4cb0-a121-000000000002', '400.0001', '0.0000',
    '41000005', 'CL-2025-0005', '2025-01-02 00:00:00', '2025-01-03 00:00:00', '2026-11-30 00:00:00', '2026-11-30 00:00:00', '10.5000', '71000005', '4f0cf0d1-1b17-4cb0-a121-000000000001', '0.0000', '0.0000',
    'ca310007-92e7-48cc-8bea-000000000007', 'CL-2025-0007', '2025-01-02 00:00:00', '2025-01-03 00:00:00', CAST(NULL AS STRING), '2028-12-31 00:00:00', '10.5000', '71000007', '4f0cf0d1-1b17-4cb0-a121-000000000001', '700.0000', '0.0000'
  ) AS (agr_cred_id, agr_cred_num, agr_cred_sign_dt, agr_cred_open_dt, agr_cred_close_dt, agr_cred_expire_dt, agr_cred_rate, customer_id, agr_cred_prod_id, total_bal_amt, total_offbal_amt)
) seed;

INSERT INTO TABLE cred_port_lp.t_agr_cred_acc PARTITION (report_dt='2026-12-06', src_sys_id='1')
SELECT agr_cred_id,
       acc_num,
       acc_type_code,
       CAST(acc_amt AS DECIMAL(18,4)) AS acc_amt
FROM (
  SELECT stack(8,
    '41000001', '45500000000000000101', 'PRINCIPAL', '979.7500',
    '41000001', '45500000000000000102', 'INTEREST', '20.2500',
    '41000002', '45500000000000000201', 'PRINCIPAL', '2000.0000',
    '41000002', '45500000000000000203', 'LIMIT', '500.0000',
    '41000003', '45500000000000000301', 'PRINCIPAL', '300.0000',
    '41000004', '45500000000000000401', 'PRINCIPAL', '400.0000',
    '41000005', '45500000000000000501', 'PRINCIPAL', '0.0000',
    '41000006', '45500000000000000601', 'PRINCIPAL', '600.0000'
  ) AS (agr_cred_id, acc_num, acc_type_code, acc_amt)
) seed;

INSERT INTO TABLE cred_port_lp_shadow.t_agr_cred_acc PARTITION (report_dt='2026-12-06', src_sys_id='2')
SELECT agr_cred_id,
       acc_num,
       acc_type_code,
       CAST(acc_amt AS DECIMAL(18,4)) AS acc_amt
FROM (
  SELECT stack(8,
    '41000001', '45500000000000000101', 'PRINCIPAL', '979.8500',
    '41000001', '45500000000000000102', 'INTEREST', '20.2500',
    '41000002', '45500000000000000201', 'PRINCIPAL', '2000.0100',
    '41000002', '45500000000000000203', 'LIMIT', '500.0000',
    '41000003', '45500000000000000301', 'PRINCIPAL', '300.0010',
    '41000004', '45500000000000000401', 'PRINCIPAL', '400.0001',
    '41000005', '45500000000000000501', 'PRINCIPAL', '0.0000',
    'ca310007-92e7-48cc-8bea-000000000007', '45500000000000000701', 'PRINCIPAL', '700.0000'
  ) AS (agr_cred_id, acc_num, acc_type_code, acc_amt)
) seed;

INSERT INTO TABLE cred_port_lp.t_fact_oper PARTITION (src_sys_id='1')
SELECT agr_cred_id,
       oper_id,
       acc_type_code,
       CAST(inc_flag AS INT) AS inc_flag,
       oper_type_id,
       CAST(oper_dttm AS TIMESTAMP) AS oper_dttm,
       CAST(oper_amt AS DECIMAL(18,4)) AS oper_amt
FROM (
  SELECT stack(5,
    '41000001', '530001', 'PRINCIPAL', '0', '24560003', '2026-06-01 10:30:00', '50.0000',
    '41000001', '530001', 'PAST_DUE_PRINCIPAL', '1', '24560003', '2026-06-01 10:30:00', '50.0000',
    '41000002', '530002', 'LIMIT', '1', '24560004', '2026-08-01 10:30:00', '500.0000',
    '41000005', '530005', 'PRINCIPAL', '0', '24560002', '2026-11-30 10:30:00', '100.0000',
    '41000006', '530006', 'PRINCIPAL', '1', '24560001', '2026-12-01 10:30:00', '600.0000'
  ) AS (agr_cred_id, oper_id, acc_type_code, inc_flag, oper_type_id, oper_dttm, oper_amt)
) seed;

INSERT INTO TABLE cred_port_lp_shadow.t_fact_oper PARTITION (src_sys_id='2')
SELECT agr_cred_id,
       oper_id,
       acc_type_code,
       CAST(inc_flag AS INT) AS inc_flag,
       oper_type_id,
       CAST(oper_dttm AS TIMESTAMP) AS oper_dttm,
       CAST(oper_amt AS DECIMAL(18,4)) AS oper_amt
FROM (
  SELECT stack(5,
    '41000001', '530001', 'PRINCIPAL', '0', 'd127cc74-214b-4a2d-b410-000000000003', '2026-06-01 10:30:00', '50.0000',
    '41000001', '530001', 'PAST_DUE_PRINCIPAL', '1', 'd127cc74-214b-4a2d-b410-000000000003', '2026-06-01 10:30:00', '50.0000',
    '41000002', '530002', 'LIMIT', '1', 'd127cc74-214b-4a2d-b410-000000000004', '2026-08-01 10:30:00', '500.0000',
    '41000005', '530005', 'PRINCIPAL', '0', 'd127cc74-214b-4a2d-b410-000000000002', '2026-11-30 10:30:00', '100.0000',
    'ca310007-92e7-48cc-8bea-000000000007', '530007', 'PRINCIPAL', '1', 'd127cc74-214b-4a2d-b410-000000000001', '2026-12-01 10:30:00', '700.0000'
  ) AS (agr_cred_id, oper_id, acc_type_code, inc_flag, oper_type_id, oper_dttm, oper_amt)
) seed;

INSERT INTO TABLE cred_port_lp.t_plan_oper PARTITION (src_sys_id='1')
SELECT agr_cred_id,
       plan_oper_id,
       acc_type_code,
       CAST(inc_flag AS INT) AS inc_flag,
       oper_type_id,
       CAST(plan_oper_dttm AS TIMESTAMP) AS plan_oper_dttm,
       CAST(plan_oper_amt AS DECIMAL(18,4)) AS plan_oper_amt,
       CAST(start_dt AS TIMESTAMP) AS start_dt,
       CAST(end_dt AS TIMESTAMP) AS end_dt
FROM (
  SELECT stack(4,
    '41000001', '630001', 'PRINCIPAL', '0', '24560002', '2026-12-15 00:00:00', '250.0000', '2025-01-03 00:00:00', '2026-09-10 00:00:00',
    '41000001', '630001', 'PRINCIPAL', '0', '24560002', '2027-01-15 00:00:00', '200.0000', '2026-09-10 00:00:00', '9999-12-31 00:00:00',
    '41000002', '630002', 'PRINCIPAL', '0', '24560002', '2026-12-15 00:00:00', '300.0000', '2025-01-03 00:00:00', '9999-12-31 00:00:00',
    '41000006', '630006', 'PRINCIPAL', '0', '24560002', '2027-01-15 00:00:00', '100.0000', '2026-12-01 00:00:00', '9999-12-31 00:00:00'
  ) AS (agr_cred_id, plan_oper_id, acc_type_code, inc_flag, oper_type_id, plan_oper_dttm, plan_oper_amt, start_dt, end_dt)
) seed;

INSERT INTO TABLE cred_port_lp_shadow.t_plan_oper PARTITION (src_sys_id='2')
SELECT agr_cred_id,
       plan_oper_id,
       acc_type_code,
       CAST(inc_flag AS INT) AS inc_flag,
       oper_type_id,
       CAST(plan_oper_dttm AS TIMESTAMP) AS plan_oper_dttm,
       CAST(plan_oper_amt AS DECIMAL(18,4)) AS plan_oper_amt,
       CAST(start_dt AS TIMESTAMP) AS start_dt,
       CAST(end_dt AS TIMESTAMP) AS end_dt
FROM (
  SELECT stack(4,
    '41000001', '630001', 'PRINCIPAL', '0', 'd127cc74-214b-4a2d-b410-000000000002', '2026-12-15 00:00:00', '250.0000', '2025-01-03 00:00:00', '2026-09-10 00:00:00',
    '41000001', '630001', 'PRINCIPAL', '0', 'd127cc74-214b-4a2d-b410-000000000002', '2027-01-15 00:00:00', '200.0100', '2026-09-10 00:00:00', '9999-12-31 00:00:00',
    '41000002', '630002', 'PRINCIPAL', '0', 'd127cc74-214b-4a2d-b410-000000000002', '2026-12-15 00:00:00', '300.0000', '2025-01-03 00:00:00', '9999-12-31 00:00:00',
    'ca310007-92e7-48cc-8bea-000000000007', '630007', 'PRINCIPAL', '0', 'd127cc74-214b-4a2d-b410-000000000002', '2027-01-15 00:00:00', '100.0000', '2026-12-01 00:00:00', '9999-12-31 00:00:00'
  ) AS (agr_cred_id, plan_oper_id, acc_type_code, inc_flag, oper_type_id, plan_oper_dttm, plan_oper_amt, start_dt, end_dt)
) seed;

INSERT INTO TABLE cred_port_lp.t_agr_cred_overdue
SELECT agr_cred_id,
       agr_cred_ovr_type_code,
       CAST(agr_cred_ovr_start_dt AS TIMESTAMP) AS agr_cred_ovr_start_dt,
       CAST(agr_cred_ovr_end_dt AS TIMESTAMP) AS agr_cred_ovr_end_dt
FROM (
  SELECT stack(3,
    '41000001', 'FIFO_PRINCIPAL', '2026-06-01 00:00:00', '2026-06-10 00:00:00',
    '41000001', 'FIFO_PRINCIPAL', '2026-08-01 00:00:00', '2026-08-06 00:00:00',
    '41000003', 'LIFO_INTEREST', '2026-12-01 00:00:00', CAST(NULL AS STRING)
  ) AS (agr_cred_id, agr_cred_ovr_type_code, agr_cred_ovr_start_dt, agr_cred_ovr_end_dt)
) seed;

INSERT INTO TABLE cred_port_lp_shadow.t_agr_cred_overdue
SELECT agr_cred_id,
       agr_cred_ovr_type_code,
       CAST(agr_cred_ovr_start_dt AS TIMESTAMP) AS agr_cred_ovr_start_dt,
       CAST(agr_cred_ovr_end_dt AS TIMESTAMP) AS agr_cred_ovr_end_dt
FROM (
  SELECT stack(3,
    '41000001', 'FIFO_PRINCIPAL', '2026-06-01 00:00:00', '2026-06-10 00:00:00',
    '41000001', 'FIFO_PRINCIPAL', '2026-08-01 00:00:00', '2026-08-07 00:00:00',
    '41000003', 'LIFO_INTEREST', '2026-12-01 00:00:00', CAST(NULL AS STRING)
  ) AS (agr_cred_id, agr_cred_ovr_type_code, agr_cred_ovr_start_dt, agr_cred_ovr_end_dt)
) seed;

INSERT INTO TABLE cred_port_lp.t_agr_cred_restruct PARTITION (src_sys_id='1')
SELECT agr_cred_id,
       CAST(restruct_dt AS TIMESTAMP) AS restruct_dt,
       CAST(restruct_default_flag AS INT) AS restruct_default_flag,
       restruct_programm_code,
       restruct_type_code
FROM (
  SELECT stack(1,
    '41000001', '2026-09-10 00:00:00', '0', 'SME_RELIEF', 'EXTEND_TERM'
  ) AS (agr_cred_id, restruct_dt, restruct_default_flag, restruct_programm_code, restruct_type_code)
) seed;

INSERT INTO TABLE cred_port_lp_shadow.t_agr_cred_restruct PARTITION (src_sys_id='2')
SELECT agr_cred_id,
       CAST(restruct_dt AS TIMESTAMP) AS restruct_dt,
       CAST(restruct_default_flag AS INT) AS restruct_default_flag,
       restruct_programm_code,
       restruct_type_code
FROM (
  SELECT stack(2,
    '41000001', '2026-09-10 00:00:00', '0', 'SME_RELIEF', 'EXTEND_TERM',
    '41000002', '2026-11-15 00:00:00', '1', 'WORKOUT', 'RATE_CHANGE'
  ) AS (agr_cred_id, restruct_dt, restruct_default_flag, restruct_programm_code, restruct_type_code)
) seed;

INSERT INTO TABLE cred_port_lp.t_agr_collat PARTITION (src_sys_id='1')
SELECT agr_collat_id,
       agr_collat_num,
       CAST(agr_collat_sign_dt AS TIMESTAMP) AS agr_collat_sign_dt,
       CAST(agr_collat_open_dt AS TIMESTAMP) AS agr_collat_open_dt,
       CAST(agr_collat_close_dt AS TIMESTAMP) AS agr_collat_close_dt,
       counterparty_id,
       agr_collat_type_code,
       CAST(collat_offbal_amt AS DECIMAL(18,4)) AS collat_offbal_amt,
       CAST(start_dt AS TIMESTAMP) AS start_dt,
       CAST(end_dt AS TIMESTAMP) AS end_dt
FROM (
  SELECT stack(4,
    '81000001', 'COL-2025-0001', '2025-01-31 00:00:00', '2025-02-01 00:00:00', CAST(NULL AS STRING), '72000001', 'PLEDGE', '500.0000', '2025-02-01 00:00:00', '2026-09-10 00:00:00',
    '81000001', 'COL-2025-0001', '2025-01-31 00:00:00', '2025-02-01 00:00:00', CAST(NULL AS STRING), '72000001', 'PLEDGE', '600.0000', '2026-09-10 00:00:00', '9999-12-31 00:00:00',
    '81000002', 'COL-2025-0002', '2025-01-31 00:00:00', '2025-02-01 00:00:00', CAST(NULL AS STRING), '72000002', 'GUARANTEE', '250.0000', '2025-02-01 00:00:00', '9999-12-31 00:00:00',
    '81000003', 'COL-2025-0003', '2025-01-31 00:00:00', '2025-02-01 00:00:00', CAST(NULL AS STRING), '72000003', 'GUARANTEE', '300.0000', '2025-02-01 00:00:00', '9999-12-31 00:00:00'
  ) AS (agr_collat_id, agr_collat_num, agr_collat_sign_dt, agr_collat_open_dt, agr_collat_close_dt, counterparty_id, agr_collat_type_code, collat_offbal_amt, start_dt, end_dt)
) seed;

INSERT INTO TABLE cred_port_lp_shadow.t_agr_collat PARTITION (src_sys_id='2')
SELECT agr_collat_id,
       agr_collat_num,
       CAST(agr_collat_sign_dt AS TIMESTAMP) AS agr_collat_sign_dt,
       CAST(agr_collat_open_dt AS TIMESTAMP) AS agr_collat_open_dt,
       CAST(agr_collat_close_dt AS TIMESTAMP) AS agr_collat_close_dt,
       counterparty_id,
       agr_collat_type_code,
       CAST(collat_offbal_amt AS DECIMAL(18,4)) AS collat_offbal_amt,
       CAST(start_dt AS TIMESTAMP) AS start_dt,
       CAST(end_dt AS TIMESTAMP) AS end_dt
FROM (
  SELECT stack(4,
    '81000001', 'COL-2025-0001', '2025-01-31 00:00:00', '2025-02-01 00:00:00', CAST(NULL AS STRING), '72000001', 'PLEDGE', '500.0000', '2025-02-01 00:00:00', '2026-09-10 00:00:00',
    '81000001', 'COL-2025-0001', '2025-01-31 00:00:00', '2025-02-01 00:00:00', CAST(NULL AS STRING), '72000001', 'PLEDGE', '600.0000', '2026-09-10 00:00:00', '9999-12-31 00:00:00',
    '81000002', 'COL-2025-0002', '2025-01-31 00:00:00', '2025-02-01 00:00:00', CAST(NULL AS STRING), '72000002', 'GUARANTEE', '250.0000', '2025-02-01 00:00:00', '9999-12-31 00:00:00',
    'da810004-6872-4893-9eb3-000000000004', 'COL-2025-0004', '2025-01-31 00:00:00', '2025-02-01 00:00:00', CAST(NULL AS STRING), '72000004', 'GUARANTEE', '300.0000', '2025-02-01 00:00:00', '9999-12-31 00:00:00'
  ) AS (agr_collat_id, agr_collat_num, agr_collat_sign_dt, agr_collat_open_dt, agr_collat_close_dt, counterparty_id, agr_collat_type_code, collat_offbal_amt, start_dt, end_dt)
) seed;

INSERT INTO TABLE cred_port_lp.t_agr_cred_x_agr_collat PARTITION (src_sys_id='1')
SELECT agr_cred_id,
       agr_collat_id,
       CAST(alloc_collat_offbal_amt AS DECIMAL(18,4)) AS alloc_collat_offbal_amt,
       CAST(start_dt AS TIMESTAMP) AS start_dt,
       CAST(end_dt AS TIMESTAMP) AS end_dt
FROM (
  SELECT stack(6,
    '41000001', '81000001', '300.0000', '2025-02-01 00:00:00', '2026-09-10 00:00:00',
    '41000002', '81000001', '200.0000', '2025-02-01 00:00:00', '2026-09-10 00:00:00',
    '41000001', '81000001', '350.0000', '2026-09-10 00:00:00', '9999-12-31 00:00:00',
    '41000002', '81000001', '250.0000', '2026-09-10 00:00:00', '9999-12-31 00:00:00',
    '41000001', '81000002', '250.0000', '2025-02-01 00:00:00', '9999-12-31 00:00:00',
    '41000006', '81000003', '300.0000', '2025-02-01 00:00:00', '9999-12-31 00:00:00'
  ) AS (agr_cred_id, agr_collat_id, alloc_collat_offbal_amt, start_dt, end_dt)
) seed;

INSERT INTO TABLE cred_port_lp_shadow.t_agr_cred_x_agr_collat PARTITION (src_sys_id='2')
SELECT agr_cred_id,
       agr_collat_id,
       CAST(alloc_collat_offbal_amt AS DECIMAL(18,4)) AS alloc_collat_offbal_amt,
       CAST(start_dt AS TIMESTAMP) AS start_dt,
       CAST(end_dt AS TIMESTAMP) AS end_dt
FROM (
  SELECT stack(6,
    '41000001', '81000001', '300.0000', '2025-02-01 00:00:00', '2026-09-10 00:00:00',
    '41000002', '81000001', '200.0000', '2025-02-01 00:00:00', '2026-09-10 00:00:00',
    '41000001', '81000001', '350.0000', '2026-09-10 00:00:00', '9999-12-31 00:00:00',
    '41000002', '81000001', '250.0000', '2026-09-10 00:00:00', '9999-12-31 00:00:00',
    '41000001', '81000002', '250.0000', '2025-02-01 00:00:00', '9999-12-31 00:00:00',
    'ca310007-92e7-48cc-8bea-000000000007', 'da810004-6872-4893-9eb3-000000000004', '300.0000', '2025-02-01 00:00:00', '9999-12-31 00:00:00'
  ) AS (agr_cred_id, agr_collat_id, alloc_collat_offbal_amt, start_dt, end_dt)
) seed;
