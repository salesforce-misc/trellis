-- Two-way EXCEPT ALL of each target in defs.txt against its query (NULL-safe; a duplicate counts).
-- One 'target|diff_rows' line each. Floats compare exactly: scores are quarters (schema.sql), so
-- every sum is exact in any order and Postgres's float sum equals Trellis's exact sum rounded once.
-- TODO(#2531): acct_codes and acct_profile compare their bpchar by value, which ignores trailing
-- blanks a copy can lose; compare format('%s', code) once #2531 is fixed.
select 'acct_view' t, count(*) from ((select id, name uname, balance*2 dbl, region from accounts where active except all select id, uname, dbl, region from public.acct_view) union all (select id, uname, dbl, region from public.acct_view except all select id, name, balance*2, region from accounts where active)) x
union all
select 'region_totals', count(*) from ((select region, count(*) n, sum(balance) total, avg(balance) from accounts group by region except all select region,n,total,avg_bal from public.region_totals) union all (select region,n,total,avg_bal from public.region_totals except all select region, count(*), sum(balance), avg(balance) from accounts group by region)) x
union all
select 'acct_order_totals', count(*) from ((select account_id, count(*) n, sum(amount), min(amount), max(amount) from orders group by 1 except all select account_id,n,total,mn,mx from public.acct_order_totals) union all (select account_id,n,total,mn,mx from public.acct_order_totals except all select account_id, count(*) n, sum(amount), min(amount), max(amount) from orders group by 1)) x
union all
select 'region_order_totals', count(*) from ((select a.region, sum(o.amount), count(*) from orders o join accounts a on o.account_id=a.id group by 1 except all select region,total,n from public.region_order_totals) union all (select region,total,n from public.region_order_totals except all select a.region, sum(o.amount), count(*) from orders o join accounts a on o.account_id=a.id group by 1)) x
union all
select 'order_view', count(*) from ((select o.id, a.name, a.region, o.amount, o.status from orders o left join accounts a on o.account_id=a.id except all select id, acct_name, region, amount, status from public.order_view) union all (select id, acct_name, region, amount, status from public.order_view except all select o.id, a.name, a.region, o.amount, o.status from orders o left join accounts a on o.account_id=a.id)) x
union all
select 'big_accts', count(*) from ((select account_id, total, n from public.acct_order_totals where total > 1700 except all select account_id, total, n from public.big_accts) union all (select account_id, total, n from public.big_accts except all select account_id, total, n from public.acct_order_totals where total > 1700)) x
union all
select 'paid_view', count(*) from ((select o.id, o.amount, a.name, a.region from orders o join accounts a on o.account_id=a.id where o.status='paid' and a.active except all select id, amount, acct_name, region from public.paid_view) union all (select id, amount, acct_name, region from public.paid_view except all select o.id, o.amount, a.name, a.region from orders o join accounts a on o.account_id=a.id where o.status='paid' and a.active)) x
union all
select 'region_paid', count(*) from ((select a.region, count(*), sum(o.amount) from orders o join accounts a on o.account_id=a.id where o.status='paid' and a.active group by 1 except all select region, n, total from public.region_paid) union all (select region, n, total from public.region_paid except all select a.region, count(*), sum(o.amount) from orders o join accounts a on o.account_id=a.id where o.status='paid' and a.active group by 1)) x
union all
select 'code_scores', count(*) from ((select code, count(*), sum(score), avg(score) from accounts where score > 100 group by code except all select code, n, total_score, avg_score from public.code_scores) union all (select code, n, total_score, avg_score from public.code_scores except all select code, count(*), sum(score), avg(score) from accounts where score > 100 group by code)) x
union all
select 'acct_codes', count(*) from ((select id, code, score*2 from accounts where active except all select id, code, score2 from public.acct_codes) union all (select id, code, score2 from public.acct_codes except all select id, code, score*2 from accounts where active)) x
union all
select 'acct_profile', count(*) from ((select a.id, r.name, a.score, t.total, a.code from accounts a join regions r on a.region=r.id left join (select account_id, sum(amount) total from orders group by 1) t on a.id=t.account_id where a.active and r.id <= 45 except all select id, region_name, score, order_total, code from public.acct_profile) union all (select id, region_name, score, order_total, code from public.acct_profile except all select a.id, r.name, a.score, t.total, a.code from accounts a join regions r on a.region=r.id left join (select account_id, sum(amount) total from orders group by 1) t on a.id=t.account_id where a.active and r.id <= 45)) x
union all
select 'region_scores', count(*) from ((select region_name, count(*), sum(score), avg(order_total) from public.acct_profile where order_total > 100 group by 1 except all select region_name, n, total_score, avg_total from public.region_scores) union all (select region_name, n, total_score, avg_total from public.region_scores except all select region_name, count(*), sum(score), avg(order_total) from public.acct_profile where order_total > 100 group by 1)) x;
