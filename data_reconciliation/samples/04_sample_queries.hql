-- Four fallback agreements and six agreements from source 2. Each ID must occur once.
SELECT src_sys_id, COUNT(*) AS loans, COUNT(DISTINCT agr_cred_id) AS distinct_loans
FROM cred_port_lp_shadow.t_agr_cred
WHERE report_dt = '2026-11-30'
GROUP BY src_sys_id
ORDER BY src_sys_id;

-- Common loan IDs, different product IDs, identical business codes and four balance deltas.
SELECT p.agr_cred_id, p.agr_cred_prod_id AS production_id, s.agr_cred_prod_id AS shadow_id,
       pd.agr_prod_code AS production_code, sd.agr_prod_code AS shadow_code,
       p.total_bal_amt AS production_balance, s.total_bal_amt AS shadow_balance,
       s.total_bal_amt - p.total_bal_amt AS delta
FROM cred_port_lp.t_agr_cred p
JOIN cred_port_lp_shadow.t_agr_cred s
  ON p.agr_cred_id = s.agr_cred_id AND p.report_dt = s.report_dt
LEFT JOIN cred_port_lp.t_xref_agr_prod pd
  ON pd.agr_cred_prod_id = p.agr_cred_prod_id AND pd.src_sys_id = p.src_sys_id
LEFT JOIN cred_port_lp_shadow.t_xref_agr_prod sd
  ON sd.agr_cred_prod_id = s.agr_cred_prod_id AND sd.src_sys_id = s.src_sys_id
WHERE p.report_dt = '2026-11-30' AND p.src_sys_id = '1'
  AND p.total_bal_amt <> s.total_bal_amt
ORDER BY p.agr_cred_id;

-- A repeated code in different source partitions is valid. IDs remain unique.
SELECT agr_prod_code, COUNT(*) AS entries, COUNT(DISTINCT agr_cred_prod_id) AS distinct_ids,
       SORT_ARRAY(COLLECT_SET(src_sys_id)) AS sources
FROM cred_port_lp_shadow.t_xref_agr_prod
GROUP BY agr_prod_code
ORDER BY agr_prod_code;

-- Compare grouped legs without assuming local operation IDs are shared.
SELECT p.agr_cred_id, p.oper_dt, p.acc_type_code, p.oper_type_code,
       p.leg_count AS production_legs, s.leg_count AS shadow_legs,
       s.total_amt - p.total_amt AS delta
FROM cred_port_lp.v_fact_oper_daily p
JOIN cred_port_lp_shadow.v_fact_oper_daily s
  USING (agr_cred_id, oper_dt, acc_type_code, inc_flag, oper_type_code)
WHERE p.total_amt <> s.total_amt OR p.leg_count <> s.leg_count
ORDER BY p.agr_cred_id;

-- All three revision events. At the boundary, only the replacement version is valid.
SELECT l.agr_cred_num, p.plan_oper_id, p.acc_type_code, p.plan_oper_dttm,
       p.plan_oper_amt, p.start_dt, p.end_dt
FROM cred_port_lp_shadow.t_plan_oper p
JOIN cred_port_lp_shadow.t_agr_cred l
  ON l.agr_cred_id = p.agr_cred_id AND l.src_sys_id = p.src_sys_id
WHERE l.report_dt = '2026-11-30'
  AND ((l.agr_cred_num = 'TL-2023-0001' AND p.plan_oper_id = 'P004')
    OR (l.agr_cred_num = 'CL-2023-0002' AND p.plan_oper_id = 'P006')
    OR (l.agr_cred_num = 'CL-2026-0002' AND p.plan_oper_id = 'P009' AND p.acc_type_code = 'INTEREST_DUE'))
ORDER BY l.agr_cred_num, p.start_dt;
