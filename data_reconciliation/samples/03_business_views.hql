-- Compare stable business codes while retaining every source row, including unresolved references.

CREATE VIEW cred_port_lp.v_agr_cred_business AS
SELECT f.agr_cred_id,
       f.agr_cred_num,
       f.agr_cred_sign_dt,
       f.agr_cred_open_dt,
       f.agr_cred_close_dt,
       f.agr_cred_expire_dt,
       f.agr_cred_rate,
       f.customer_id,
       COALESCE(d.agr_prod_code, CONCAT('UNMAPPED:', f.agr_cred_prod_id)) AS agr_prod_code,
       f.total_bal_amt,
       f.total_offbal_amt,
       f.report_dt,
       f.src_sys_id
FROM cred_port_lp.t_agr_cred f
LEFT JOIN cred_port_lp.t_xref_agr_prod d
  ON f.agr_cred_prod_id = d.agr_cred_prod_id AND f.src_sys_id = d.src_sys_id;

CREATE VIEW cred_port_lp.v_fact_oper_business AS
SELECT f.agr_cred_id,
       f.oper_id,
       f.acc_type_code,
       f.inc_flag,
       COALESCE(d.oper_type_code, CONCAT('UNMAPPED:', f.oper_type_id)) AS oper_type_code,
       f.oper_dttm,
       f.oper_amt,
       f.src_sys_id
FROM cred_port_lp.t_fact_oper f
LEFT JOIN cred_port_lp.t_xref_oper_type d
  ON f.oper_type_id = d.oper_type_id AND f.src_sys_id = d.src_sys_id;

CREATE VIEW cred_port_lp.v_plan_oper_business AS
SELECT f.agr_cred_id,
       f.plan_oper_id,
       f.acc_type_code,
       f.inc_flag,
       COALESCE(d.oper_type_code, CONCAT('UNMAPPED:', f.oper_type_id)) AS oper_type_code,
       f.plan_oper_dttm,
       f.plan_oper_amt,
       f.start_dt,
       f.end_dt,
       f.src_sys_id
FROM cred_port_lp.t_plan_oper f
LEFT JOIN cred_port_lp.t_xref_oper_type d
  ON f.oper_type_id = d.oper_type_id AND f.src_sys_id = d.src_sys_id;

CREATE VIEW cred_port_lp_shadow.v_agr_cred_business AS
SELECT f.agr_cred_id,
       f.agr_cred_num,
       f.agr_cred_sign_dt,
       f.agr_cred_open_dt,
       f.agr_cred_close_dt,
       f.agr_cred_expire_dt,
       f.agr_cred_rate,
       f.customer_id,
       COALESCE(d.agr_prod_code, CONCAT('UNMAPPED:', f.agr_cred_prod_id)) AS agr_prod_code,
       f.total_bal_amt,
       f.total_offbal_amt,
       f.report_dt,
       f.src_sys_id
FROM cred_port_lp_shadow.t_agr_cred f
LEFT JOIN cred_port_lp_shadow.t_xref_agr_prod d
  ON f.agr_cred_prod_id = d.agr_cred_prod_id AND f.src_sys_id = d.src_sys_id;

CREATE VIEW cred_port_lp_shadow.v_fact_oper_business AS
SELECT f.agr_cred_id,
       f.oper_id,
       f.acc_type_code,
       f.inc_flag,
       COALESCE(d.oper_type_code, CONCAT('UNMAPPED:', f.oper_type_id)) AS oper_type_code,
       f.oper_dttm,
       f.oper_amt,
       f.src_sys_id
FROM cred_port_lp_shadow.t_fact_oper f
LEFT JOIN cred_port_lp_shadow.t_xref_oper_type d
  ON f.oper_type_id = d.oper_type_id AND f.src_sys_id = d.src_sys_id;

CREATE VIEW cred_port_lp_shadow.v_plan_oper_business AS
SELECT f.agr_cred_id,
       f.plan_oper_id,
       f.acc_type_code,
       f.inc_flag,
       COALESCE(d.oper_type_code, CONCAT('UNMAPPED:', f.oper_type_id)) AS oper_type_code,
       f.plan_oper_dttm,
       f.plan_oper_amt,
       f.start_dt,
       f.end_dt,
       f.src_sys_id
FROM cred_port_lp_shadow.t_plan_oper f
LEFT JOIN cred_port_lp_shadow.t_xref_oper_type d
  ON f.oper_type_id = d.oper_type_id AND f.src_sys_id = d.src_sys_id;

-- Operational IDs are local to the source. Keep counts as well as amounts for same-day events.

CREATE VIEW cred_port_lp.v_fact_oper_daily AS
SELECT agr_cred_id,
       CAST(oper_dttm AS DATE) AS oper_dt,
       acc_type_code,
       inc_flag,
       oper_type_code,
       COUNT(*) AS leg_count,
       SUM(oper_amt) AS total_amt
FROM cred_port_lp.v_fact_oper_business
GROUP BY agr_cred_id, CAST(oper_dttm AS DATE), acc_type_code, inc_flag, oper_type_code;

CREATE VIEW cred_port_lp_shadow.v_fact_oper_daily AS
SELECT agr_cred_id,
       CAST(oper_dttm AS DATE) AS oper_dt,
       acc_type_code,
       inc_flag,
       oper_type_code,
       COUNT(*) AS leg_count,
       SUM(oper_amt) AS total_amt
FROM cred_port_lp_shadow.v_fact_oper_business
GROUP BY agr_cred_id, CAST(oper_dttm AS DATE), acc_type_code, inc_flag, oper_type_code;
