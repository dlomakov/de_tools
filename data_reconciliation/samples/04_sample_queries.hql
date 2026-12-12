-- Four different decimal positions. All four differences also appear on the principal accounts.
SELECT p.agr_cred_id,
       p.total_bal_amt AS production_balance,
       s.total_bal_amt AS shadow_balance,
       s.total_bal_amt - p.total_bal_amt AS delta
FROM cred_port_lp.t_agr_cred p
JOIN cred_port_lp_shadow.t_agr_cred s
  ON p.agr_cred_id = s.agr_cred_id AND p.report_dt = s.report_dt
WHERE p.report_dt = '2026-12-06' AND s.report_dt = '2026-12-06'
  AND p.src_sys_id = '1' AND s.src_sys_id = '2'
  AND p.total_bal_amt <> s.total_bal_amt
ORDER BY p.agr_cred_id;

-- One remapped product retains its business meaning. Another contract changes product.
SELECT p.agr_cred_id,
       p.agr_cred_prod_id AS production_id, s.agr_cred_prod_id AS shadow_id,
       pd.agr_prod_code AS production_code, sd.agr_prod_code AS shadow_code,
       pd.agr_prod_name AS production_label, sd.agr_prod_name AS shadow_label
FROM cred_port_lp.t_agr_cred p
JOIN cred_port_lp_shadow.t_agr_cred s
  ON p.agr_cred_id = s.agr_cred_id AND p.report_dt = s.report_dt
LEFT JOIN cred_port_lp.t_xref_agr_prod pd ON pd.agr_cred_prod_id = p.agr_cred_prod_id
LEFT JOIN cred_port_lp_shadow.t_xref_agr_prod sd ON sd.agr_cred_prod_id = s.agr_cred_prod_id
WHERE p.report_dt = '2026-12-06' AND s.report_dt = '2026-12-06'
  AND p.src_sys_id = '1' AND s.src_sys_id = '2'
  AND p.agr_cred_id IN ('41000001', '41000004')
ORDER BY p.agr_cred_id;

-- Two versions of the same repayment leg, before and after the September restructuring.
SELECT agr_cred_id, plan_oper_id, start_dt, end_dt, plan_oper_dttm, plan_oper_amt
FROM cred_port_lp.t_plan_oper
WHERE src_sys_id = '1' AND agr_cred_id = '41000001' AND plan_oper_id = '630001'
ORDER BY start_dt;
