-- Load each statement once after 01_create.hql. Each table needs a real Parquet footer.

INSERT INTO TABLE cred_port_lp.t_xref_agr_prod
SELECT '14253645', 'TERM_LOAN', 'Term loan', array(12, 24, 36);

INSERT INTO TABLE cred_port_lp_shadow.t_xref_agr_prod
SELECT '4f0cf0d1-1b17-4cb0-a121-000000000001', 'TERM_LOAN', 'term loan', array('12', '24', '36');

INSERT INTO TABLE cred_port_lp.t_xref_oper_type
SELECT '24560002', 'REPAY', 'Repayment';

INSERT INTO TABLE cred_port_lp.t_xref_oper_type
SELECT '24560003', 'TRANSFER_OVERDUE', 'Transfer to overdue';

INSERT INTO TABLE cred_port_lp_shadow.t_xref_oper_type PARTITION (src_sys_id='2')
SELECT 'd127cc74-214b-4a2d-b410-000000000002', 'REPAY', 'repayment';

INSERT INTO TABLE cred_port_lp_shadow.t_xref_oper_type PARTITION (src_sys_id='2')
SELECT 'd127cc74-214b-4a2d-b410-000000000003', 'TRANSFER_OVERDUE', 'transfer to overdue';

INSERT INTO TABLE cred_port_lp.t_agr_cred PARTITION (report_dt='2026-12-06', src_sys_id='1')
SELECT '41000001', 'CL-2025-0001', CAST('2025-01-02 00:00:00' AS TIMESTAMP),
       CAST('2025-01-03 00:00:00' AS TIMESTAMP), CAST(NULL AS TIMESTAMP),
       CAST('2028-12-31 00:00:00' AS TIMESTAMP), CAST('10.5000' AS DECIMAL(7,4)), '71000001',
       '14253645', CAST('1000.0000' AS DECIMAL(18,4)), CAST('0.0000' AS DECIMAL(18,4));

INSERT INTO TABLE cred_port_lp_shadow.t_agr_cred PARTITION (report_dt='2026-12-06', src_sys_id='2')
SELECT '41000001', 'CL-2025-0001', CAST('2025-01-02 00:00:00' AS TIMESTAMP),
       CAST('2025-01-03 00:00:00' AS TIMESTAMP), CAST(NULL AS TIMESTAMP),
       CAST('2028-12-31 00:00:00' AS TIMESTAMP), CAST('10.5000' AS DECIMAL(7,4)), '71000001',
       '4f0cf0d1-1b17-4cb0-a121-000000000001', CAST('1000.1000' AS DECIMAL(18,4)),
       CAST('0.0000' AS DECIMAL(18,4));

INSERT INTO TABLE cred_port_lp.t_agr_cred_acc PARTITION (report_dt='2026-12-06', src_sys_id='1')
SELECT '41000001', '45500000000000000101', 'PRINCIPAL', CAST('979.7500' AS DECIMAL(18,4));

INSERT INTO TABLE cred_port_lp.t_agr_cred_acc PARTITION (report_dt='2026-12-06', src_sys_id='1')
SELECT '41000001', '45500000000000000102', 'INTEREST', CAST('20.2500' AS DECIMAL(18,4));

INSERT INTO TABLE cred_port_lp_shadow.t_agr_cred_acc PARTITION (src_sys_id='2', report_dt='2026-12-06')
SELECT '41000001', '45500000000000000101', 'PRINCIPAL', CAST('979.8500' AS DECIMAL(18,4));

INSERT INTO TABLE cred_port_lp_shadow.t_agr_cred_acc PARTITION (src_sys_id='2', report_dt='2026-12-06')
SELECT '41000001', '45500000000000000102', 'INTEREST', CAST('20.2500' AS DECIMAL(18,4));

INSERT INTO TABLE cred_port_lp.t_fact_oper PARTITION (src_sys_id='1')
SELECT '41000001', '530001', 'PRINCIPAL', CAST('0' AS INT), '24560003',
       CAST('2026-06-01 10:30:00' AS TIMESTAMP), CAST('50.0000' AS DECIMAL(18,4));

INSERT INTO TABLE cred_port_lp_shadow.t_fact_oper PARTITION (src_sys_id='2')
SELECT '41000001', '530001', 'PRINCIPAL', CAST('0' AS BIGINT), 'd127cc74-214b-4a2d-b410-000000000003',
       CAST('2026-06-01 10:30:00' AS TIMESTAMP), CAST('50.0000' AS DECIMAL(18,4));

INSERT INTO TABLE cred_port_lp.t_plan_oper PARTITION (src_sys_id='1')
SELECT '41000001', '630001', 'PRINCIPAL', CAST('0' AS INT), '24560002',
       CAST('2026-12-15 00:00:00' AS TIMESTAMP), CAST('250.0000' AS DECIMAL(18,4)),
       CAST('2025-01-03 00:00:00' AS TIMESTAMP), CAST('2026-09-10 00:00:00' AS TIMESTAMP);

-- The catalog declares INT. Write an INT64 Parquet column to this partition only.
INSERT OVERWRITE DIRECTORY '${hivevar:case_root}/t_plan_oper/src_sys_id=2' USING PARQUET
SELECT p.agr_cred_id, p.plan_oper_id, p.acc_type_code, CAST(p.inc_flag AS BIGINT) AS inc_flag,
       s.oper_type_id, p.plan_oper_dttm, p.plan_oper_amt, p.start_dt, p.end_dt
FROM cred_port_lp.t_plan_oper p
JOIN cred_port_lp.t_xref_oper_type d ON d.oper_type_id = p.oper_type_id
JOIN cred_port_lp_shadow.t_xref_oper_type s ON s.oper_type_code = d.oper_type_code
WHERE p.src_sys_id = '1' AND s.src_sys_id = '2';

ALTER TABLE cred_port_lp_shadow.t_plan_oper ADD PARTITION (src_sys_id='2')
LOCATION '${hivevar:case_root}/t_plan_oper/src_sys_id=2';

INSERT INTO TABLE cred_port_lp.t_agr_cred_overdue
SELECT '41000001', 'FIFO_PRINCIPAL', CAST('2026-06-01 00:00:00' AS TIMESTAMP),
       CAST('2026-06-10 00:00:00' AS TIMESTAMP);

INSERT INTO TABLE cred_port_lp.t_agr_cred_restruct PARTITION (src_sys_id='1')
SELECT '41000001', CAST('2026-09-10 00:00:00' AS TIMESTAMP), CAST('0' AS INT), 'SME_RELIEF',
       'EXTEND_TERM';

INSERT INTO TABLE cred_port_lp_shadow.t_agr_cred_restruct PARTITION (src_sys_id='2')
SELECT '41000001', CAST('2026-09-10 00:00:00' AS TIMESTAMP), CAST('0' AS INT), 'EXTEND_TERM',
       'SME_RELIEF';

INSERT INTO TABLE cred_port_lp.t_agr_collat PARTITION (src_sys_id='1')
SELECT '81000001', 'COL-2025-0001', CAST('2025-01-31 00:00:00' AS TIMESTAMP),
       CAST('2025-02-01 00:00:00' AS TIMESTAMP), CAST(NULL AS TIMESTAMP), '72000001', 'PLEDGE',
       CAST('500.0000' AS DECIMAL(18,4)), CAST('2025-02-01 00:00:00' AS TIMESTAMP),
       CAST('2026-09-10 00:00:00' AS TIMESTAMP);

INSERT INTO TABLE cred_port_lp_shadow.t_agr_collat PARTITION (src_sys_id='2')
SELECT '81000001', 'COL-2025-0001', CAST('2025-01-31 00:00:00' AS TIMESTAMP),
       CAST('2025-02-01 00:00:00' AS TIMESTAMP), CAST(NULL AS TIMESTAMP), '72000001', 'PLEDGE',
       CAST('500.0000' AS DECIMAL(20,2)), CAST('2025-02-01 00:00:00' AS TIMESTAMP),
       CAST('2026-09-10 00:00:00' AS TIMESTAMP);

INSERT INTO TABLE cred_port_lp.t_agr_cred_x_agr_collat PARTITION (src_sys_id='1')
SELECT '41000001', '81000001', CAST('500.0000' AS DECIMAL(18,4)),
       CAST('2025-02-01 00:00:00' AS TIMESTAMP), CAST('2026-09-10 00:00:00' AS TIMESTAMP);

INSERT INTO TABLE cred_port_lp_shadow.t_agr_cred_x_agr_collat PARTITION (src_sys_id='2')
SELECT '41000001', '81000001', CAST('500.0000' AS DECIMAL(18,4)),
       CAST('2025-02-01 00:00:00' AS TIMESTAMP), CAST('2026-09-10 00:00:00' AS TIMESTAMP),
       CAST('500.0000' AS DECIMAL(18,4));
