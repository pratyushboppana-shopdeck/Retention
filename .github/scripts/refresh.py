#!/usr/bin/env python3
"""Refresh data.json from Metabase (BigQuery), standard library only.

Produces two datasets on the canonical go-live >1000 base:
  * curve  -> per weekly-cohort W1..W7 3K-retention (feeds the chart)
  * diag   -> per-seller diagnosis for all charted cohorts (Oct-2025 W41 onward; feeds the drill-down):
              weekly spend sp0..sp7, reason bucket, and current GC/GM/KAM (card 7753)
Reason buckets follow the agreed framework (cards 11435/11610/12049/12206), precedence
1->7, median cutoffs for performance & RTO. Only rewrites data.json when the data changes.
"""
import json, os, re, sys, urllib.request, urllib.error, urllib.parse, csv as csvmod, io
from datetime import datetime, timezone, timedelta

MB_URL = os.environ.get("METABASE_URL", "https://metabase.kaip.in").rstrip("/")
EMAIL = os.environ["METABASE_USER_EMAIL"]
PASSWORD = os.environ["METABASE_PASSWORD"]
DB = int(os.environ.get("METABASE_DB", "6"))
OUT = os.environ.get("OUT_FILE", "data.json")

BUCKETS = ["Ad-account / platform block", "Payment / funding block", "No activation / no demand",
           "Poor ad performance", "Fulfilment / RTO", "Elective pause / no refill", "Other / unclassified"]
BIDX = {b: i for i, b in enumerate(BUCKETS)}

# The series starts at ISO 2025-W41 (Mon 2025-10-06), the first COMPLETE week of
# October. Cutting on a calendar date instead of a week boundary creates a stub
# cohort: the old '2025-11-01' cut put just 2 sellers in W44 (only its Nov 1-2 days
# qualified), which is why the dashboard had to omit October entirely. Every month
# label groups the ISO weeks whose Monday falls in it, so Oct 25 = W41..W44.
CURVE_SQL = r"""
WITH
-- Late ramp. A seller already spending on HIT long before their first >Rs1000 week never
-- "went live" that week; they just crossed a line. Measured 2026-W36..W49: 3,328 of 3,349
-- go-lives cleared Rs1000 within one ISO week of their first Rs100 week, 21 took two to four,
-- and 8 took longer. Those 8 land in a cohort months after they started, and -- because the
-- GC/GM cutoff below is the first Rs100 DAY, not the Rs1000 week -- they are credited to
-- whoever held them back then. Example: ZUNASIKA (699c16f724d180a241b2e5a3), a seller since
-- Feb 2026 spending Rs50-850 a week from June, first Rs1000 week 2026-W45, GM attributed to
-- the Mar-2026 holder though the account moved on in Sep. Four ISO weeks is the cut: it keeps
-- every plausible slow first month and drops only the 8.
late_ramp AS (
  SELECT seller_id FROM nushop.gc_view_3 WHERE team_mapping='HIT' GROUP BY 1
  HAVING DATE_DIFF(MIN(IF(marketing_spend>1000,start_date,NULL)),
                   MIN(IF(marketing_spend>=100,start_date,NULL)), ISOWEEK) > 4
),
golive AS (
  SELECT seller_id, MIN(start_date) AS golive_date, FORMAT_DATE('%G-W%V', MIN(start_date)) AS golive_iso_week
  FROM nushop.gc_view_3 WHERE marketing_spend > 1000 AND team_mapping = 'HIT'
    AND seller_id NOT IN (SELECT seller_id FROM late_ramp)
  GROUP BY seller_id
  HAVING MIN(start_date) >= DATE '2025-10-06'
     AND DATE_TRUNC(MIN(start_date),ISOWEEK) < DATE_TRUNC(CURRENT_DATE(),ISOWEEK)
),
weekly_spend AS (
  SELECT cs.seller_id, cs.golive_iso_week, DATE_DIFF(gv.start_date, cs.golive_date, ISOWEEK) AS rel_week, SUM(gv.marketing_spend) AS week_spend
  FROM golive cs JOIN nushop.gc_view_3 gv ON cs.seller_id = gv.seller_id
  WHERE DATE_DIFF(gv.start_date, cs.golive_date, ISOWEEK) BETWEEN 1 AND 7 GROUP BY 1,2,3
),
flags AS (
  SELECT seller_id, golive_iso_week,
    MAX(IF(rel_week=1 AND week_spend>=3000,1,0)) s1, MAX(IF(rel_week=2 AND week_spend>=3000,1,0)) s2,
    MAX(IF(rel_week=3 AND week_spend>=3000,1,0)) s3, MAX(IF(rel_week=4 AND week_spend>=3000,1,0)) s4,
    MAX(IF(rel_week=5 AND week_spend>=3000,1,0)) s5, MAX(IF(rel_week=6 AND week_spend>=3000,1,0)) s6,
    MAX(IF(rel_week=7 AND week_spend>=3000,1,0)) s7
  FROM weekly_spend GROUP BY 1,2
),
cohort_counts AS (
  SELECT golive_iso_week, COUNT(*) golives, DATE_DIFF(CURRENT_DATE(), MIN(golive_date), ISOWEEK) weeks_elapsed
  FROM golive GROUP BY golive_iso_week
)
SELECT c.golive_iso_week AS Cohort, c.golives AS `go-lives`, c.weeks_elapsed AS weeks_elapsed,
  IF(c.weeks_elapsed>1, ROUND(100*COALESCE(SUM(f.s1),0)/c.golives,2), NULL) W1,
  IF(c.weeks_elapsed>2, ROUND(100*COALESCE(SUM(f.s2),0)/c.golives,2), NULL) W2,
  IF(c.weeks_elapsed>3, ROUND(100*COALESCE(SUM(f.s3),0)/c.golives,2), NULL) W3,
  IF(c.weeks_elapsed>4, ROUND(100*COALESCE(SUM(f.s4),0)/c.golives,2), NULL) W4,
  IF(c.weeks_elapsed>5, ROUND(100*COALESCE(SUM(f.s5),0)/c.golives,2), NULL) W5,
  IF(c.weeks_elapsed>6, ROUND(100*COALESCE(SUM(f.s6),0)/c.golives,2), NULL) W6,
  IF(c.weeks_elapsed>7, ROUND(100*COALESCE(SUM(f.s7),0)/c.golives,2), NULL) W7
FROM cohort_counts c LEFT JOIN flags f USING (golive_iso_week)
GROUP BY c.golive_iso_week, c.golives, c.weeks_elapsed ORDER BY c.golive_iso_week
"""

DIAG_SQL = r"""
WITH
-- Late ramp. A seller already spending on HIT long before their first >Rs1000 week never
-- "went live" that week; they just crossed a line. Measured 2026-W36..W49: 3,328 of 3,349
-- go-lives cleared Rs1000 within one ISO week of their first Rs100 week, 21 took two to four,
-- and 8 took longer. Those 8 land in a cohort months after they started, and -- because the
-- GC/GM cutoff below is the first Rs100 DAY, not the Rs1000 week -- they are credited to
-- whoever held them back then. Example: ZUNASIKA (699c16f724d180a241b2e5a3), a seller since
-- Feb 2026 spending Rs50-850 a week from June, first Rs1000 week 2026-W45, GM attributed to
-- the Mar-2026 holder though the account moved on in Sep. Four ISO weeks is the cut: it keeps
-- every plausible slow first month and drops only the 8.
late_ramp AS (
  SELECT seller_id FROM nushop.gc_view_3 WHERE team_mapping='HIT' GROUP BY 1
  HAVING DATE_DIFF(MIN(IF(marketing_spend>1000,start_date,NULL)),
                   MIN(IF(marketing_spend>=100,start_date,NULL)), ISOWEEK) > 4
),
golive AS (
  SELECT seller_id, MIN(start_date) AS golive_date, FORMAT_DATE('%G-W%V', MIN(start_date)) AS gw
  FROM nushop.gc_view_3 WHERE marketing_spend > 1000 AND team_mapping='HIT'
    AND seller_id NOT IN (SELECT seller_id FROM late_ramp)
  GROUP BY seller_id
  HAVING MIN(start_date) >= DATE '2025-10-06'
     AND DATE_TRUNC(MIN(start_date),ISOWEEK) < DATE_TRUNC(CURRENT_DATE(),ISOWEEK)
),
sw AS (
  SELECT g.seller_id,
    SUM(IF(DATE_DIFF(v.start_date,g.golive_date,ISOWEEK)=0,v.marketing_spend,0)) sp0,
    SUM(IF(DATE_DIFF(v.start_date,g.golive_date,ISOWEEK)=1,v.marketing_spend,0)) sp1,
    SUM(IF(DATE_DIFF(v.start_date,g.golive_date,ISOWEEK)=2,v.marketing_spend,0)) sp2,
    SUM(IF(DATE_DIFF(v.start_date,g.golive_date,ISOWEEK)=3,v.marketing_spend,0)) sp3,
    SUM(IF(DATE_DIFF(v.start_date,g.golive_date,ISOWEEK)=4,v.marketing_spend,0)) sp4,
    SUM(IF(DATE_DIFF(v.start_date,g.golive_date,ISOWEEK)=5,v.marketing_spend,0)) sp5,
    SUM(IF(DATE_DIFF(v.start_date,g.golive_date,ISOWEEK)=6,v.marketing_spend,0)) sp6,
    SUM(IF(DATE_DIFF(v.start_date,g.golive_date,ISOWEEK)=7,v.marketing_spend,0)) sp7,
    SUM(IF(DATE_DIFF(v.start_date,g.golive_date,ISOWEEK) BETWEEN 0 AND 3,v.rtos,0)) rto03,
    SUM(IF(DATE_DIFF(v.start_date,g.golive_date,ISOWEEK) BETWEEN 0 AND 3,v.total_orders,0)) ord03
  FROM golive g JOIN nushop.gc_view_3 v ON v.seller_id=g.seller_id GROUP BY 1
),
-- Cumulative marketing spend since go-live, to date, and the relative week it first reached
-- Rs 30,000 (the "eventually reaches 30K" chart; owner chose ever-to-date, 2026-10-16).
c30 AS (
  -- First relative week in which cumulative spend since go-live crosses each level, plus how far
  -- the seller's own spend history actually runs (max_rw) so "had the chance to reach by week w"
  -- can be answered per seller rather than assumed from the cohort clock alone.
  SELECT seller_id, CAST(ROUND(MAX(cum)) AS INT64) cum_spend,
    MIN(IF(cum>=10000, rw, NULL)) wk_to_10k,
    MIN(IF(cum>=20000, rw, NULL)) wk_to_20k,
    MIN(IF(cum>=50000, rw, NULL)) wk_to_50k,
    MAX(rw) max_rw,
    MIN(IF(cum>=30000, rw, NULL)) wk_to_30k
  FROM (SELECT seller_id, rw, SUM(sp) OVER (PARTITION BY seller_id ORDER BY rw) cum FROM (
    SELECT g.seller_id, DATE_DIFF(v.start_date,g.golive_date,ISOWEEK) rw, SUM(COALESCE(v.marketing_spend,0)) sp
    FROM golive g JOIN nushop.gc_view_3 v ON v.seller_id=g.seller_id
    WHERE v.start_date>=g.golive_date GROUP BY 1,2))
  GROUP BY 1
),
ord AS (
  SELECT g.seller_id, COUNT(*) n_orders_02,
    SUM(oi.selling_price*oi.quantity+oi.cod_charge+oi.delivery_fees-oi.total_discount) gmv02
  FROM golive g JOIN nushop.orderitems oi ON oi.seller_id=g.seller_id
  WHERE DATE(oi.createdat)>=DATE '2025-10-14' AND DATE(oi.createdat,'Asia/Kolkata')>=DATE '2025-10-15'
    AND oi.seller_last_status NOT IN ('initiated','enqueued','invalid') AND oi.awb_no!='None' AND oi.in_house_status!='awb_expired'
    AND DATE_DIFF(DATE(oi.createdat,'Asia/Kolkata'),g.golive_date,ISOWEEK) BETWEEN 0 AND 2 GROUP BY 1
),
fb AS (
  SELECT g.seller_id, SUM(f.spend) fb_sp, SUM(f.impressions) imp, SUM(f.clicks) clk
  FROM golive g JOIN fb_marketings.fb_marketing_insights f ON f.seller_id=g.seller_id
  WHERE f.breakdown_key IS NULL AND DATE(f.spend_date)>=DATE '2025-10-14'
    AND DATE(f.spend_date,'Asia/Kolkata')>=DATE '2025-10-15'
    AND DATE_DIFF(DATE(f.spend_date,'Asia/Kolkata'),g.golive_date,ISOWEEK) BETWEEN 0 AND 2 GROUP BY 1
),
-- Ad-account block: a blocking ticket created <= W3 that is NOT resolved by W3.
-- Resolution = status 'completed' AND completed within W3. status 'pending'/'closed' = unresolved
-- (per business rule). The FB fb_ad_account_block_history (card 12049) is NOT used as a driver
-- here: it flags DISABLED even for sellers actively spending (stale/secondary-account noise).
adtix AS (
  SELECT g.seller_id,1 ad_impact FROM golive g JOIN nushop.workboard_tasks t ON t.seller_id=g.seller_id
  WHERE t.source='crm_initiated' AND t.created_by IS NOT NULL AND DATE(t.created_at)>=DATE '2025-09-01'
    AND t.sub_type IN ('ad_account_suspension','ad_account_blocked','business_manager_verification','business_manager_restricted','pixel_inactive','page_restricted','ad_account_hacked','business_manager_access','account_restricted','account_permanently_restricted','page_unpublished','ad_account_has_limit')
    AND DATE_DIFF(DATE(t.created_at,'Asia/Kolkata'),g.golive_date,ISOWEEK)<=3
    AND (t.status!='completed' OR DATE_DIFF(DATE(t.completed_at,'Asia/Kolkata'),g.golive_date,ISOWEEK)>3) GROUP BY 1
),
paytix AS (
  SELECT g.seller_id,1 pay_impact FROM golive g JOIN nushop.workboard_tasks t ON t.seller_id=g.seller_id
  WHERE t.source='crm_initiated' AND t.created_by IS NOT NULL AND DATE(t.created_at)>=DATE '2025-09-01'
    AND t.sub_type IN ('payment_failed','transactions_failure','change_payment_method')
    AND DATE_DIFF(DATE(t.created_at,'Asia/Kolkata'),g.golive_date,ISOWEEK)<=3
    AND (t.status!='completed' OR DATE_DIFF(DATE(t.completed_at,'Asia/Kolkata'),g.golive_date,ISOWEEK)>3) GROUP BY 1
),
mgr AS (SELECT seller_id, MAX(gc_name) gc, MAX(gm_name) gm, MAX(kam_name) kam FROM `blitzscale-prod-project.analytics.seller_console_metrics_summary` GROUP BY 1),
-- Lead source and offer, normalised as card 11931 does. Source = the seller's latest Salesforce
-- lead. Offer (owner, 2026-10-16): the latest lead carrying a REAL offer; else the latest lead
-- with any value at all ('NA' = an explicit no-offer); else 'No offer recorded' -- which is
-- almost always a lead whose offer field nobody filled, not a missing lead.
-- Auto-TS vs Manual-TS A/B arm (owner, 2026-10-22), from the seller's latest auto_ts_sellers record:
-- auto = active / paused / graduated, or flagged manually_moved_to_control (kept in the arm it was
-- assigned -- intention to treat); manual = control; none = no record. Only Apr-2026+ go-lives are
-- a usable A/B: earlier records are sparse and were attached weeks late.
tsarm AS (
  SELECT seller_id, CASE
    WHEN a.status IN ('active','paused','graduated') OR IFNULL(a.flags,'') LIKE '%manually_moved_to_control%' THEN 'auto'
    WHEN a.status = 'control' THEN 'manual' ELSE 'none' END ts_arm
  FROM (SELECT seller_id, ARRAY_AGG(STRUCT(status, flags) ORDER BY updated_at DESC LIMIT 1)[OFFSET(0)] a
        FROM `blitzscale-prod-project.nushop.auto_ts_sellers` GROUP BY 1)
),
sfl AS (
  SELECT REGEXP_REPLACE(TRIM(Seller_ID__c),r'^"|"$','') seller_id, TRIM(Source__c) src, TRIM(Offers__c) o,
    COALESCE(DATE(TIMESTAMP(Website_Form_Filled_D_T__c),'Asia/Kolkata'),DATE(TIMESTAMP(CreatedDate),'Asia/Kolkata')) d,
    TIMESTAMP(CreatedDate) c
  FROM `blitzscale-prod-project.salesforce.Lead`
  WHERE Seller_ID__c IS NOT NULL AND LOWER(TRIM(Seller_ID__c)) NOT IN ('na','n/a','null','')
),
sfl_latest AS (SELECT seller_id, src, o FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY seller_id ORDER BY d DESC, c DESC) rn FROM sfl) WHERE rn=1),
sfl_offer AS (SELECT seller_id, o FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY seller_id ORDER BY d DESC, c DESC) rn FROM sfl
  WHERE o IS NOT NULL AND o NOT IN ('','NA')) WHERE rn=1),
sfl_any AS (SELECT seller_id, o FROM (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY seller_id ORDER BY d DESC, c DESC) rn FROM sfl
  WHERE o IS NOT NULL AND o!='') WHERE rn=1),
lead AS (
  SELECT l.seller_id,
    CASE
      WHEN l.src IN ('Marketing Lead','Marketing Leads') THEN 'Marketing Lead'
      WHEN l.src IN ('Website Inbound','Channel Partner','FOS') THEN l.src
      WHEN l.src = 'app leads' THEN 'App leads'
      WHEN l.src IS NULL OR l.src='' THEN 'No lead'
      ELSE 'Other' END source,
    CASE
      WHEN COALESCE(f.o,a.o) IN ('Zero(0) SD','0% Commission 1st Month','0% Commission for First 30 Days') THEN 'Zero(SD)'
      WHEN COALESCE(f.o,a.o) IN ('2K+5K','₹2K Deposit + ₹5K Marketing') THEN '2K+5K'
      WHEN COALESCE(f.o,a.o) IN ('5K+5K','₹5K Deposit + ₹5K Marketing') THEN '5K+5K'
      WHEN COALESCE(f.o,a.o) IN ('5k SD post 10k Spend','₹5K Credit After ₹10K Spend') THEN '5k SD post 10k'
      WHEN COALESCE(f.o,a.o) IN ('5k SD post 15k Spend','₹5K Credit After ₹15K Spend') THEN '5k SD post 15k'
      WHEN COALESCE(f.o,a.o) IN ('5k+0% Commission','₹5K Credit + 0% Commission Combo') THEN '5k+0% Comm'
      -- new deposit+marketing tiers (owner, 2026-11-13); both graded Good by override, see GB_FORCE_GOOD
      WHEN COALESCE(f.o,a.o) IN ('10K+5K','₹10K Deposit + ₹5K Marketing') THEN '10K+5K'
      WHEN COALESCE(f.o,a.o) IN ('15K+10K','₹15K Deposit + ₹10K Marketing') THEN '15K+10K'
      WHEN COALESCE(f.o,a.o) = 'NA' THEN 'NA'
      WHEN COALESCE(f.o,a.o) IS NULL THEN 'No offer recorded'
      ELSE 'Other' END offer
  FROM sfl_latest l LEFT JOIN sfl_offer f USING(seller_id) LEFT JOIN sfl_any a USING(seller_id)
),
base AS (
  SELECT g.seller_id, g.gw, FORMAT_DATE('%Y-%m', g.golive_date) gmo,
    COALESCE(ld.offer,'No offer recorded') offer, COALESCE(ld.source,'No lead') source,
    COALESCE(c30.cum_spend,0) cum_spend, c30.wk_to_30k, COALESCE(tsa.ts_arm,'none') ts_arm,
    c30.wk_to_10k, c30.wk_to_20k, c30.wk_to_50k, c30.max_rw,
    ROUND(sw.sp0) sp0,ROUND(sw.sp1) sp1,ROUND(sw.sp2) sp2,ROUND(sw.sp3) sp3,ROUND(sw.sp4) sp4,ROUND(sw.sp5) sp5,ROUND(sw.sp6) sp6,ROUND(sw.sp7) sp7,
    IF(g.golive_date<=DATE_SUB(CURRENT_DATE(),INTERVAL 28 DAY),1,0) w3_mature,
    IF(sw.sp3>=3000,1,0) retained_w3,
    COALESCE(o.n_orders_02,0) orders02, COALESCE(o.gmv02,0) gmv02,
    SAFE_DIVIDE(fb.fb_sp,o.gmv02) sgmv, SAFE_DIVIDE(sw.rto03,sw.ord03) rto_rate,
    COALESCE(a.ad_impact,0) ad_impact, COALESCE(p.pay_impact,0) pay_impact,
    COALESCE(NULLIF(m.gc,''),'-') gc, COALESCE(NULLIF(m.gm,''),'-') gm, COALESCE(NULLIF(m.kam,''),'-') kam
  FROM golive g LEFT JOIN sw USING(seller_id) LEFT JOIN ord o USING(seller_id) LEFT JOIN fb USING(seller_id)
  LEFT JOIN adtix a USING(seller_id) LEFT JOIN paytix p USING(seller_id) LEFT JOIN mgr m USING(seller_id)
  LEFT JOIN lead ld USING(seller_id) LEFT JOIN c30 USING(seller_id) LEFT JOIN tsarm tsa USING(seller_id)
),
med AS (SELECT APPROX_QUANTILES(sgmv,2)[OFFSET(1)] m_sgmv, APPROX_QUANTILES(rto_rate,2)[OFFSET(1)] m_rto FROM base WHERE w3_mature=1 AND retained_w3=0)
SELECT b.seller_id, b.gw AS golive_iso_week, b.gmo AS golive_month, b.offer, b.source, b.cum_spend, b.wk_to_30k, b.ts_arm, b.sp0,b.sp1,b.sp2,b.sp3,b.sp4,b.sp5,b.sp6,b.sp7,
  b.wk_to_10k, b.wk_to_20k, b.wk_to_50k, b.max_rw,
  -- the measured values themselves, so the Spend ramp tab can bucket on fixed economic cuts
  -- instead of "above the median dropper", and show the real number next to each bucket
  ROUND(b.sgmv,4) sgmv_v, ROUND(b.rto_rate,4) rto_v, b.orders02 ord02_v, CAST(ROUND(b.gmv02) AS INT64) gmv02_v,
  CASE
    WHEN b.ad_impact=1 THEN 'Ad-account / platform block'
    WHEN b.pay_impact=1 THEN 'Payment / funding block'
    WHEN b.orders02=0 AND b.gmv02<=0 THEN 'No activation / no demand'
    WHEN b.sgmv > med.m_sgmv THEN 'Poor ad performance'
    WHEN b.rto_rate > med.m_rto THEN 'Fulfilment / RTO'
    WHEN b.orders02>0 THEN 'Elective pause / no refill'
    ELSE 'Other / unclassified'
  END bucket,
  b.gc, b.gm, b.kam
FROM base b CROSS JOIN med ORDER BY b.gw, b.seller_id
"""


def login():
    body = json.dumps({"username": EMAIL, "password": PASSWORD}).encode()
    req = urllib.request.Request(MB_URL + "/api/session", data=body, method="POST")
    req.add_header("Content-Type", "application/json")
    with urllib.request.urlopen(req, timeout=60) as r:
        return json.loads(r.read())["id"]


def run_csv(session, sql, timeout=300):
    """Run native SQL, return CSV text (no row cap via the /csv endpoint).
    Served from the batched job when prefetch() already fetched this exact SQL."""
    if sql in _BATCH:
        return _BATCH[sql]
    query = {"database": DB, "type": "native", "native": {"query": sql}, "parameters": []}
    data = urllib.parse.urlencode({"query": json.dumps(query)}).encode()
    req = urllib.request.Request(MB_URL + "/api/dataset/csv", data=data, method="POST")
    req.add_header("Content-Type", "application/x-www-form-urlencoded")
    req.add_header("X-Metabase-Session", session)
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode("utf-8", "replace")


# ---- ONE BigQuery job for the whole refresh (quota, owner 2026-12-14) ----------------------------
# BigQuery bills a job for each table COLUMN it reads, once, however many sub-queries read it. Run
# one by one, these queries re-read the same data again and again -- GCGM, GCGMS and UNASSIGN each
# read the same 17 months of nushop.changeslogs (initial_value/final_value are ~17 GiB a year; no
# WHERE on subcategory can prune that, the table is only partitioned by day) and MOVES reads a
# subset of it. Measured from the quota proxy's dry runs on 2026-12-14: 129 GiB one by one,
# 36 GiB as one job. So every query is sent in one job: each inside its own (...) so CTE names
# cannot collide, each row as TO_JSON_STRING, split back here into the exact CSV its parser reads.
# Values are only strings, INT64s and ROUNDed floats (dates/timestamps are FORMAT_*ed in SQL), so
# the round trip is exact. Any failure, or a query that came back empty (no header to rebuild),
# falls back to running that query alone, i.e. to the old behaviour -- never a lost snapshot.
_BATCH = {}


def _cell(v):
    if v is None:
        return ""
    if isinstance(v, bool):
        return "true" if v else "false"
    if isinstance(v, (list, dict)):
        return json.dumps(v)
    return str(v)


def prefetch(session, sqls):
    uniq = list(dict.fromkeys(s for s in sqls if s))
    parts = ["SELECT %d AS q__, TO_JSON_STRING(t) AS j__ FROM (\n%s\n) t" % (i, s.strip().rstrip(";"))
             for i, s in enumerate(uniq)]
    try:
        text = run_csv(session, "\nUNION ALL\n".join(parts), timeout=900)
        got = {i: [] for i in range(len(uniq))}
        for r in csvmod.DictReader(io.StringIO(text)):
            got[int(r["q__"])].append(json.loads(r["j__"]))
    except Exception as e:                                       # noqa: BLE001
        print(f"  ! batched query failed ({str(e)[:200]}); running the queries one by one",
              file=sys.stderr)
        return
    for i, s in enumerate(uniq):
        rows = got[i]
        if not rows:
            continue
        buf = io.StringIO()
        w = csvmod.writer(buf)
        w.writerow(list(rows[0].keys()))
        for r in rows:
            w.writerow([_cell(v) for v in r.values()])
        _BATCH[s] = buf.getvalue()
    print(f"  batched job: {len(_BATCH)} of {len(uniq)} queries served from one BigQuery job")


def run_card_csv(session, card_id):
    """Run a saved Metabase card, return CSV text. Used for the incentive-team
    rosters, which live in cards rather than in BigQuery."""
    req = urllib.request.Request(MB_URL + f"/api/card/{card_id}/query/csv", data=b"", method="POST")
    req.add_header("Content-Type", "application/x-www-form-urlencoded")
    req.add_header("X-Metabase-Session", session)
    with urllib.request.urlopen(req, timeout=300) as r:
        return r.read().decode("utf-8", "replace")


OFFERS = ["5K+5K", "5k+0% Comm", "5k SD post 15k", "5k SD post 10k", "2K+5K", "Zero(SD)",
          "10K+5K", "15K+10K", "Other", "NA", "No offer recorded"]
SOURCES = ["Marketing Lead", "Website Inbound", "Channel Partner", "FOS", "App leads", "Other", "No lead"]


def parse_diag(csv_text):
    rows = list(csvmod.DictReader(io.StringIO(csv_text)))
    out = []
    ix = lambda v, arr: arr.index(v) if v in arr else arr.index("Other")
    for r in rows:
        def gi(k):
            try:
                return int(round(float(r.get(k) or 0)))
            except ValueError:
                return 0

        def gf(k):
            # None, not 0 -- a null S/GMV (no GMV at all) is a different statement from 0.0
            v = (r.get(k) or "").strip()
            if not v:
                return None
            try:
                return round(float(v), 4)
            except ValueError:
                return None
        out.append({
            "s": r["seller_id"], "w": r["golive_iso_week"],
            "sp": [gi("sp1"), gi("sp2"), gi("sp3"), gi("sp4"), gi("sp5"), gi("sp6"), gi("sp7")],
            "s0": gi("sp0"),           # go-live week (W0) spend; kept out of sp so sp[k-1] stays Wk
            "b": BIDX.get((r.get("bucket") or "").strip(), 6),
            "gc": r.get("gc") or "-", "gm": r.get("gm") or "-", "kam": r.get("kam") or "-",
            "mo": r.get("golive_month") or "",
            "of": ix((r.get("offer") or "No offer recorded").strip(), OFFERS),
            "so": ix((r.get("source") or "No lead").strip(), SOURCES),
            "cs": gi("cum_spend"),
            "w30": gi("wk_to_30k") if (r.get("wk_to_30k") or "").strip() else -1,
            # wk: first relative week each spend level was crossed, -1 = never (so far).
            # mrw: last relative week this seller has any gc_view_3 row for.
            "wk": [gi("wk_to_10k") if (r.get("wk_to_10k") or "").strip() else -1,
                   gi("wk_to_20k") if (r.get("wk_to_20k") or "").strip() else -1,
                   gi("wk_to_30k") if (r.get("wk_to_30k") or "").strip() else -1,
                   gi("wk_to_50k") if (r.get("wk_to_50k") or "").strip() else -1],
            "mrw": gi("max_rw"),
            "sg": gf("sgmv_v"), "rto": gf("rto_v"),
            "o02": gi("ord02_v"), "g02": gi("gmv02_v"),
            "ta": {"auto": 0, "manual": 1}.get((r.get("ts_arm") or "").strip(), 2),
        })
    return out


# Go-live GC/GM (point-in-time, card 11381 attribution) x W1-W7 3K retention (>1000 base),
# aggregated per (go-live ISO week, role, person). Feeds the "GC & GM retention" tab.
GCGM_SQL = r"""
WITH
-- Late ramp. A seller already spending on HIT long before their first >Rs1000 week never
-- "went live" that week; they just crossed a line. Measured 2026-W36..W49: 3,328 of 3,349
-- go-lives cleared Rs1000 within one ISO week of their first Rs100 week, 21 took two to four,
-- and 8 took longer. Those 8 land in a cohort months after they started, and -- because the
-- GC/GM cutoff below is the first Rs100 DAY, not the Rs1000 week -- they are credited to
-- whoever held them back then. Example: ZUNASIKA (699c16f724d180a241b2e5a3), a seller since
-- Feb 2026 spending Rs50-850 a week from June, first Rs1000 week 2026-W45, GM attributed to
-- the Mar-2026 holder though the account moved on in Sep. Four ISO weeks is the cut: it keeps
-- every plausible slow first month and drops only the 8.
late_ramp AS (
  SELECT seller_id FROM nushop.gc_view_3 WHERE team_mapping='HIT' GROUP BY 1
  HAVING DATE_DIFF(MIN(IF(marketing_spend>1000,start_date,NULL)),
                   MIN(IF(marketing_spend>=100,start_date,NULL)), ISOWEEK) > 4
),
total_spend AS (
  SELECT seller_id, DATE(date) spend_date, spend/1.18 spend FROM `nushop.marketing_spends`
    WHERE DATE(date) >= DATE_SUB(CURRENT_DATE(),INTERVAL 9000 DAY) AND DATE(date) <= DATE_SUB(CURRENT_DATE(),INTERVAL 2 DAY) AND marketing_channel!='whatsapp'
  UNION ALL SELECT seller_id, spend_date, spend FROM `nushop.google_marketing_insights_master` WHERE breakdown_key IS NULL AND spend_date >= DATE_SUB(CURRENT_DATE(),INTERVAL 1 DAY)
  UNION ALL SELECT seller_id, DATE(spend_date,"Asia/Kolkata"), spend FROM `fb_marketings.fb_marketing_insights` WHERE breakdown_key IS NULL AND DATE(spend_date) >= DATE_SUB(CURRENT_DATE(),INTERVAL 2 DAY) AND DATE(spend_date,"Asia/Kolkata") >= DATE_SUB(CURRENT_DATE(),INTERVAL 1 DAY)
),
daily_spend AS (SELECT seller_id, spend_date, SUM(spend) marketing_spend FROM total_spend GROUP BY 1,2),
go_live AS (SELECT seller_id, MIN(spend_date) go_live_date FROM daily_spend WHERE marketing_spend>=100 GROUP BY 1),
-- the first Rs100 day can fall a few days before the first >1000 ISO week, and 2026-W01 starts on
-- 29 Dec: a 2026-01-01 cut here left 108 of W01's 140 go-lives with no go-live GC
sellers AS (SELECT * FROM go_live WHERE go_live_date >= DATE '2025-12-01'),
ev AS (SELECT DISTINCT seller_id, CASE WHEN subcategory LIKE '%growth_consultant%' THEN 'GC' ELSE 'GM' END role,
   IF(REGEXP_CONTAINS(initial_value,r'^[0-9a-f]{24}$'),initial_value,NULL) prev_id,
   IF(REGEXP_CONTAINS(final_value,r'^[0-9a-f]{24}$'),final_value,NULL) new_id, createdat
  FROM nushop.changeslogs WHERE DATE(createdat) >= DATE '2025-07-01' AND createdat >= TIMESTAMP('2025-07-01') AND (subcategory LIKE '%growth_consultant%' OR subcategory LIKE '%growth_manager%') AND seller_id IN (SELECT seller_id FROM sellers)),
ev2 AS (SELECT * FROM ev WHERE prev_id IS NOT NULL OR new_id IS NOT NULL),
cutoffs AS (SELECT seller_id, TIMESTAMP(go_live_date,'Asia/Kolkata') cutoff, TIMESTAMP(DATE_ADD(go_live_date,INTERVAL 1 DAY),'Asia/Kolkata') grace_end FROM sellers),
ce AS (SELECT c.seller_id evt_key, c.cutoff, c.grace_end, e.role, e.prev_id, e.new_id, e.createdat FROM cutoffs c JOIN ev2 e USING(seller_id)),
b AS (SELECT evt_key, role, new_id person_id FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY evt_key,role ORDER BY createdat DESC, new_id IS NULL) rn FROM ce WHERE createdat < cutoff) WHERE rn=1),
b_held AS (SELECT evt_key, role, new_id person_id FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY evt_key,role ORDER BY createdat DESC) rn FROM ce WHERE createdat<cutoff AND new_id IS NOT NULL) WHERE rn=1),
a AS (SELECT evt_key, role, COALESCE(prev_id, IF(createdat<grace_end,new_id,NULL)) person_id FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY evt_key,role ORDER BY createdat ASC, prev_id IS NULL) rn FROM ce WHERE createdat>=cutoff) WHERE rn=1),
resolved AS (SELECT k.evt_key, k.role, COALESCE(b.person_id, IF(b.evt_key IS NULL, a.person_id, NULL), bh.person_id) person_id
  FROM (SELECT DISTINCT evt_key, role FROM ce UNION DISTINCT SELECT seller_id, r FROM cutoffs CROSS JOIN UNNEST(['GC','GM']) r) k
  LEFT JOIN b USING(evt_key,role) LEFT JOIN b_held bh USING(evt_key,role) LEFT JOIN a USING(evt_key,role)),
gl AS (SELECT s.seller_id, gc.person_id golive_gc_id, gm.person_id golive_gm_id FROM sellers s
  LEFT JOIN resolved gc ON gc.evt_key=s.seller_id AND gc.role='GC' LEFT JOIN resolved gm ON gm.evt_key=s.seller_id AND gm.role='GM'),
mygl AS (SELECT seller_id, MIN(start_date) gd, FORMAT_DATE('%G-W%V',MIN(start_date)) gw FROM nushop.gc_view_3 WHERE marketing_spend>1000 AND team_mapping='HIT' AND seller_id NOT IN (SELECT seller_id FROM late_ramp) GROUP BY 1 HAVING MIN(start_date)>=DATE '2025-12-29'),  -- 2026-W01 starts 29 Dec
-- W3 OWNER (owner's rule, 2026-12-14). Retention responsibility follows an INTERNAL GC/GM
-- reassignment: a seller handed to another GC between W0 and W3 is the new GC's to retain.
-- Both ends are read from the SAME source -- card 18719's daily snapshot
-- table_snapshots.seller_manager_mappings -- so a difference means that snapshot itself saw a
-- handover, never a disagreement between two sources. Three rules make it safe:
--   * DOMINANT GC over the week, not the GC on one day. The snapshot flickers: a one-day
--     stand-in that reverts the next day. 40% of 2026-W47 sellers differ between "most days in
--     W3" and "last day of W3", and a raw distinct-count says 66% of sellers changed GC in
--     W0-W3 where the dominant rule says 15%.
--   * BOTH ends required. growth_consultant_id is NULL on every snapshot row before 2026-10-14,
--     so cohorts whose W0 or W3 week predates that keep the go-live GC from changeslogs.
--   * INTERNAL moves only. A seller who is in revival, hypercare, churn or self-serve at W3
--     stays with the go-live GC: the move IS the failure (those sellers retain at ~0%), so the
--     receiving GC must not inherit a guaranteed miss.
-- While W3 is still running the owner is read from the days elapsed so far, so an ongoing
-- week's attribution is provisional in the same way its spend is.
pocsnap AS (
  SELECT seller_id, DATE(created_at) d, growth_consultant_id gcid, growth_manager_id gmid,
         seller_account_status ast, seller_internal_status ist
  FROM `table_snapshots.seller_manager_mappings`
  WHERE DATE(created_at) >= DATE_SUB(CURRENT_DATE(), INTERVAL 150 DAY)
    AND DATE(created_at) <= CURRENT_DATE()
    AND REGEXP_CONTAINS(seller_id, r'^[0-9a-f]{24}$')),
pocwin AS (
  SELECT seller_id, DATE_TRUNC(gd,ISOWEEK) w0s, DATE_ADD(DATE_TRUNC(gd,ISOWEEK),INTERVAL 6 DAY) w0e,
         DATE_ADD(DATE_TRUNC(gd,ISOWEEK),INTERVAL 21 DAY) w3s,
         LEAST(DATE_ADD(DATE_TRUNC(gd,ISOWEEK),INTERVAL 27 DAY), CURRENT_DATE()) w3e
  FROM mygl),
pocday AS (
  SELECT w.seller_id, s.d, s.gcid, s.gmid, s.ast, s.ist,
         s.d BETWEEN w.w0s AND w.w0e inw0, s.d BETWEEN w.w3s AND w.w3e inw3
  FROM pocwin w JOIN pocsnap s ON s.seller_id=w.seller_id AND s.d BETWEEN w.w0s AND w.w3e),
poc_gc0 AS (SELECT seller_id, ARRAY_AGG(id ORDER BY n DESC, l DESC LIMIT 1)[OFFSET(0)] id FROM
  (SELECT seller_id, gcid id, COUNT(*) n, MAX(d) l FROM pocday WHERE inw0 AND gcid IS NOT NULL GROUP BY 1,2) GROUP BY 1),
poc_gc3 AS (SELECT seller_id, ARRAY_AGG(id ORDER BY n DESC, l DESC LIMIT 1)[OFFSET(0)] id FROM
  (SELECT seller_id, gcid id, COUNT(*) n, MAX(d) l FROM pocday WHERE inw3 AND gcid IS NOT NULL GROUP BY 1,2) GROUP BY 1),
pocst AS (SELECT seller_id, ARRAY_AGG(STRUCT(ast,ist) ORDER BY d DESC LIMIT 1)[OFFSET(0)] r
  FROM pocday WHERE inw3 GROUP BY 1),
-- ROSTER (owner, 2026-12-14): the 'Team structure' sheet is the only list of current GCs and
-- their GMs. Anyone not on it has left the system; their sellers were redistributed to a current
-- GC or sent to hypercare, so for those sellers we take the CURRENT assignment. The GM is read
-- off the roster, never resolved separately, so a GC and their manager cannot disagree.
roster AS (SELECT * FROM UNNEST(__ROSTER__)),
curgc AS (SELECT seller_id, ARRAY_AGG(gcid ORDER BY d DESC LIMIT 1)[OFFSET(0)] id
  FROM pocsnap WHERE gcid IS NOT NULL AND d >= DATE_SUB(CURRENT_DATE(), INTERVAL 10 DAY) GROUP BY 1),
eff0 AS (
  SELECT m.seller_id,
    (st.r.ast='hit' AND NOT REGEXP_CONTAINS(LOWER(COALESCE(st.r.ist,'')), r'revival|hypercare|churn')
      AND g0.id IS NOT NULL AND g3.id IS NOT NULL AND g3.id<>g0.id) handed,
    g3.id w3_gc, gl.golive_gc_id gl_gc, gl.golive_gm_id gl_gm, c.id now_gc
  FROM mygl m LEFT JOIN gl ON gl.seller_id=m.seller_id
    LEFT JOIN poc_gc0 g0 ON g0.seller_id=m.seller_id LEFT JOIN poc_gc3 g3 ON g3.seller_id=m.seller_id
    LEFT JOIN pocst st ON st.seller_id=m.seller_id LEFT JOIN curgc c ON c.seller_id=m.seller_id),
eff_base AS (
  SELECT e.seller_id,
    CASE WHEN e.handed AND rw.gc_id IS NOT NULL THEN e.w3_gc
         WHEN rg.gc_id IS NOT NULL THEN e.gl_gc
         WHEN rn.gc_id IS NOT NULL THEN e.now_gc END gc_id,
    CASE WHEN e.handed AND rw.gc_id IS NOT NULL THEN rw.nm
         WHEN rg.gc_id IS NOT NULL THEN rg.nm
         WHEN rn.gc_id IS NOT NULL THEN rn.nm END gc_nm,
    CASE WHEN e.handed AND rw.gc_id IS NOT NULL THEN rw.gm
         WHEN rg.gc_id IS NOT NULL THEN rg.gm
         WHEN rn.gc_id IS NOT NULL THEN rn.gm END gm_nm,
    (e.handed AND rw.gc_id IS NOT NULL) gc_moved,
    (NOT (e.handed AND rw.gc_id IS NOT NULL) AND rg.gc_id IS NULL AND rn.gc_id IS NOT NULL) gc_redist,
    e.gl_gc prev_gc_id, e.gl_gm prev_gm_id
  FROM eff0 e
  LEFT JOIN roster rw ON rw.gc_id=e.w3_gc
  LEFT JOIN roster rg ON rg.gc_id=e.gl_gc
  LEFT JOIN roster rn ON rn.gc_id=e.now_gc),
-- GM = whom the OWNING GC reports to TODAY (owner, 2026-12-22): the seller stays with its W3 owner,
-- but that GC is shown under their current GM, not the GM the Team structure sheet had on 14 Dec.
-- One GM per GC -- the GM most of that GC's sellers sit under on the latest complete snapshot day
-- (today's rows can be partial) -- so a GC and their manager can never disagree. First run moved
-- Mohd Asif (42 of 42 sellers under Vipin Gautam; the sheet still said Mohammed Moin). Shown with
-- the roster's spelling when the GM is on it, else the users name; no snapshot row -> roster GM.
gcgm_now AS (
  SELECT gcid, ARRAY_AGG(gmid ORDER BY n DESC, gmid LIMIT 1)[OFFSET(0)] gmid FROM (
    SELECT gcid, gmid, COUNT(*) n FROM pocsnap
    WHERE d = (SELECT MAX(d) FROM pocsnap WHERE d < CURRENT_DATE()) AND gcid IS NOT NULL AND gmid IS NOT NULL
    GROUP BY 1,2) GROUP BY 1),
gmroster AS (SELECT * FROM UNNEST(__GMROSTER__)),
eff AS (
  SELECT b.* REPLACE(COALESCE(gr.nm,
           NULLIF(TRIM(CONCAT(COALESCE(gu.first_name,''),' ',COALESCE(gu.last_name,''))),''),
           b.gm_nm) AS gm_nm)
  FROM eff_base b
  LEFT JOIN gcgm_now g ON g.gcid=b.gc_id
  LEFT JOIN gmroster gr ON gr.gm_id=g.gmid
  LEFT JOIN nushop.users gu ON gu._id=g.gmid),
wk AS (SELECT m.seller_id, m.gw, DATE_DIFF(CURRENT_DATE(), m.gd, ISOWEEK) we,
   SUM(IF(DATE_DIFF(v.start_date,m.gd,ISOWEEK)=1,v.marketing_spend,0)) s1, SUM(IF(DATE_DIFF(v.start_date,m.gd,ISOWEEK)=2,v.marketing_spend,0)) s2,
   SUM(IF(DATE_DIFF(v.start_date,m.gd,ISOWEEK)=3,v.marketing_spend,0)) s3, SUM(IF(DATE_DIFF(v.start_date,m.gd,ISOWEEK)=4,v.marketing_spend,0)) s4,
   SUM(IF(DATE_DIFF(v.start_date,m.gd,ISOWEEK)=5,v.marketing_spend,0)) s5, SUM(IF(DATE_DIFF(v.start_date,m.gd,ISOWEEK)=6,v.marketing_spend,0)) s6,
   SUM(IF(DATE_DIFF(v.start_date,m.gd,ISOWEEK)=7,v.marketing_spend,0)) s7
   FROM mygl m JOIN nushop.gc_view_3 v ON v.seller_id=m.seller_id GROUP BY 1,2,3),
enr AS (SELECT w.gw, w.we, IF(w.s1>=3000,1,0) r1,IF(w.s2>=3000,1,0) r2,IF(w.s3>=3000,1,0) r3,IF(w.s4>=3000,1,0) r4,IF(w.s5>=3000,1,0) r5,IF(w.s6>=3000,1,0) r6,IF(w.s7>=3000,1,0) r7,
   -- '~none' = no owning GC on the roster (go-live GC left, nobody on the roster holds the seller
   -- today). Kept as its own row so each week's go-lives add up to the cohort (Offers tab) count.
   COALESCE(eff.gc_nm,'~none') gc, COALESCE(eff.gm_nm,'~none') gm
   FROM wk w LEFT JOIN eff ON eff.seller_id=w.seller_id)
SELECT gw, MAX(we) we, 'GC' role, gc name, COUNT(*) n, SUM(r1) r1,SUM(r2) r2,SUM(r3) r3,SUM(r4) r4,SUM(r5) r5,SUM(r6) r6,SUM(r7) r7 FROM enr WHERE gc IS NOT NULL GROUP BY gw,gc
UNION ALL
SELECT gw, MAX(we) we, 'GM' role, gm name, COUNT(*) n, SUM(r1),SUM(r2),SUM(r3),SUM(r4),SUM(r5),SUM(r6),SUM(r7) FROM enr WHERE gm IS NOT NULL GROUP BY gw,gm
ORDER BY role, gw, name
"""


# Go-lives with no owning GC on the roster (owner, 2026-12-22). Until then they were dropped, so the
# GC & GM tab's go-lives per week fell short of the Offers tab's (2026-W47: 187 vs 232). index.html
# shows them as an unranked last row under these exact names.
NO_OWNER_GC = "No current GC"
NO_OWNER_GM = "No current GM"


def parse_gcgm(csv_text):
    rows = list(csvmod.DictReader(io.StringIO(csv_text)))
    weeks, gc, gm = {}, [], []
    for r in rows:
        gw = r["gw"]
        try:
            weeks[gw] = int(r["we"])
        except (TypeError, ValueError):
            continue
        nm = (r["name"] or "").strip()
        if nm == "~none":
            nm = NO_OWNER_GC if r["role"] == "GC" else NO_OWNER_GM
        rec = [gw, nm, int(r["n"])] + [int(r["r%d" % k]) for k in range(1, 8)]
        (gc if r["role"] == "GC" else gm).append(rec)
    return {"weeks": weeks, "gc": gc, "gm": gm}


# Per-seller go-live GC/GM + OPEN POINTERS (card 10550 tasks, blocking types only, + SOS),
# last 3 months of go-lives. Feeds the GC/GM tab's seller drill-down.
GCGMS_SQL = r"""
WITH
-- Late ramp. A seller already spending on HIT long before their first >Rs1000 week never
-- "went live" that week; they just crossed a line. Measured 2026-W36..W49: 3,328 of 3,349
-- go-lives cleared Rs1000 within one ISO week of their first Rs100 week, 21 took two to four,
-- and 8 took longer. Those 8 land in a cohort months after they started, and -- because the
-- GC/GM cutoff below is the first Rs100 DAY, not the Rs1000 week -- they are credited to
-- whoever held them back then. Example: ZUNASIKA (699c16f724d180a241b2e5a3), a seller since
-- Feb 2026 spending Rs50-850 a week from June, first Rs1000 week 2026-W45, GM attributed to
-- the Mar-2026 holder though the account moved on in Sep. Four ISO weeks is the cut: it keeps
-- every plausible slow first month and drops only the 8.
late_ramp AS (
  SELECT seller_id FROM nushop.gc_view_3 WHERE team_mapping='HIT' GROUP BY 1
  HAVING DATE_DIFF(MIN(IF(marketing_spend>1000,start_date,NULL)),
                   MIN(IF(marketing_spend>=100,start_date,NULL)), ISOWEEK) > 4
),
total_spend AS (
  SELECT seller_id, DATE(date) spend_date, spend/1.18 spend FROM `nushop.marketing_spends`
    WHERE DATE(date) >= DATE_SUB(CURRENT_DATE(),INTERVAL 9000 DAY) AND DATE(date) <= DATE_SUB(CURRENT_DATE(),INTERVAL 2 DAY) AND marketing_channel!='whatsapp'
  UNION ALL SELECT seller_id, spend_date, spend FROM `nushop.google_marketing_insights_master` WHERE breakdown_key IS NULL AND spend_date >= DATE_SUB(CURRENT_DATE(),INTERVAL 1 DAY)
  UNION ALL SELECT seller_id, DATE(spend_date,"Asia/Kolkata"), spend FROM `fb_marketings.fb_marketing_insights` WHERE breakdown_key IS NULL AND DATE(spend_date) >= DATE_SUB(CURRENT_DATE(),INTERVAL 2 DAY) AND DATE(spend_date,"Asia/Kolkata") >= DATE_SUB(CURRENT_DATE(),INTERVAL 1 DAY)
),
daily_spend AS (SELECT seller_id, spend_date, SUM(spend) marketing_spend FROM total_spend GROUP BY 1,2),
go_live AS (SELECT seller_id, MIN(spend_date) go_live_date FROM daily_spend WHERE marketing_spend>=100 GROUP BY 1),
-- the first Rs100 day can fall a few days before the first >1000 ISO week, and 2026-W01 starts on
-- 29 Dec: a 2026-01-01 cut here left 108 of W01's 140 go-lives with no go-live GC
sellers AS (SELECT * FROM go_live WHERE go_live_date >= DATE '2025-12-01'),
ev AS (SELECT DISTINCT seller_id, CASE WHEN subcategory LIKE '%growth_consultant%' THEN 'GC' ELSE 'GM' END role,
   IF(REGEXP_CONTAINS(initial_value,r'^[0-9a-f]{24}$'),initial_value,NULL) prev_id,
   IF(REGEXP_CONTAINS(final_value,r'^[0-9a-f]{24}$'),final_value,NULL) new_id, createdat
  FROM nushop.changeslogs WHERE DATE(createdat) >= DATE '2025-07-01' AND createdat >= TIMESTAMP('2025-07-01') AND (subcategory LIKE '%growth_consultant%' OR subcategory LIKE '%growth_manager%') AND seller_id IN (SELECT seller_id FROM sellers)),
ev2 AS (SELECT * FROM ev WHERE prev_id IS NOT NULL OR new_id IS NOT NULL),
cutoffs AS (SELECT seller_id, TIMESTAMP(go_live_date,'Asia/Kolkata') cutoff, TIMESTAMP(DATE_ADD(go_live_date,INTERVAL 1 DAY),'Asia/Kolkata') grace_end FROM sellers),
ce AS (SELECT c.seller_id evt_key, c.cutoff, c.grace_end, e.role, e.prev_id, e.new_id, e.createdat FROM cutoffs c JOIN ev2 e USING(seller_id)),
b AS (SELECT evt_key, role, new_id person_id FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY evt_key,role ORDER BY createdat DESC, new_id IS NULL) rn FROM ce WHERE createdat < cutoff) WHERE rn=1),
b_held AS (SELECT evt_key, role, new_id person_id FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY evt_key,role ORDER BY createdat DESC) rn FROM ce WHERE createdat<cutoff AND new_id IS NOT NULL) WHERE rn=1),
a AS (SELECT evt_key, role, COALESCE(prev_id, IF(createdat<grace_end,new_id,NULL)) person_id FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY evt_key,role ORDER BY createdat ASC, prev_id IS NULL) rn FROM ce WHERE createdat>=cutoff) WHERE rn=1),
resolved AS (SELECT k.evt_key, k.role, COALESCE(b.person_id, IF(b.evt_key IS NULL, a.person_id, NULL), bh.person_id) person_id
  FROM (SELECT DISTINCT evt_key, role FROM ce UNION DISTINCT SELECT seller_id, r FROM cutoffs CROSS JOIN UNNEST(['GC','GM']) r) k
  LEFT JOIN b USING(evt_key,role) LEFT JOIN b_held bh USING(evt_key,role) LEFT JOIN a USING(evt_key,role)),
gl AS (SELECT s.seller_id, gc.person_id golive_gc_id, gm.person_id golive_gm_id FROM sellers s
  LEFT JOIN resolved gc ON gc.evt_key=s.seller_id AND gc.role='GC' LEFT JOIN resolved gm ON gm.evt_key=s.seller_id AND gm.role='GM'),
mygl AS (SELECT seller_id, MIN(start_date) gd FROM nushop.gc_view_3 WHERE marketing_spend>1000 AND team_mapping='HIT' AND seller_id NOT IN (SELECT seller_id FROM late_ramp) GROUP BY 1
  HAVING DATE_TRUNC(MIN(start_date),ISOWEEK) >= DATE_TRUNC(DATE_SUB(CURRENT_DATE(),INTERVAL 3 MONTH),ISOWEEK)),
-- W3 OWNER (owner's rule, 2026-12-14). Retention responsibility follows an INTERNAL GC/GM
-- reassignment: a seller handed to another GC between W0 and W3 is the new GC's to retain.
-- Both ends are read from the SAME source -- card 18719's daily snapshot
-- table_snapshots.seller_manager_mappings -- so a difference means that snapshot itself saw a
-- handover, never a disagreement between two sources. Three rules make it safe:
--   * DOMINANT GC over the week, not the GC on one day. The snapshot flickers: a one-day
--     stand-in that reverts the next day. 40% of 2026-W47 sellers differ between "most days in
--     W3" and "last day of W3", and a raw distinct-count says 66% of sellers changed GC in
--     W0-W3 where the dominant rule says 15%.
--   * BOTH ends required. growth_consultant_id is NULL on every snapshot row before 2026-10-14,
--     so cohorts whose W0 or W3 week predates that keep the go-live GC from changeslogs.
--   * INTERNAL moves only. A seller who is in revival, hypercare, churn or self-serve at W3
--     stays with the go-live GC: the move IS the failure (those sellers retain at ~0%), so the
--     receiving GC must not inherit a guaranteed miss.
-- While W3 is still running the owner is read from the days elapsed so far, so an ongoing
-- week's attribution is provisional in the same way its spend is.
pocsnap AS (
  SELECT seller_id, DATE(created_at) d, growth_consultant_id gcid, growth_manager_id gmid,
         seller_account_status ast, seller_internal_status ist
  FROM `table_snapshots.seller_manager_mappings`
  WHERE DATE(created_at) >= DATE_SUB(CURRENT_DATE(), INTERVAL 150 DAY)
    AND DATE(created_at) <= CURRENT_DATE()
    AND REGEXP_CONTAINS(seller_id, r'^[0-9a-f]{24}$')),
pocwin AS (
  SELECT seller_id, DATE_TRUNC(gd,ISOWEEK) w0s, DATE_ADD(DATE_TRUNC(gd,ISOWEEK),INTERVAL 6 DAY) w0e,
         DATE_ADD(DATE_TRUNC(gd,ISOWEEK),INTERVAL 21 DAY) w3s,
         LEAST(DATE_ADD(DATE_TRUNC(gd,ISOWEEK),INTERVAL 27 DAY), CURRENT_DATE()) w3e
  FROM mygl),
pocday AS (
  SELECT w.seller_id, s.d, s.gcid, s.gmid, s.ast, s.ist,
         s.d BETWEEN w.w0s AND w.w0e inw0, s.d BETWEEN w.w3s AND w.w3e inw3
  FROM pocwin w JOIN pocsnap s ON s.seller_id=w.seller_id AND s.d BETWEEN w.w0s AND w.w3e),
poc_gc0 AS (SELECT seller_id, ARRAY_AGG(id ORDER BY n DESC, l DESC LIMIT 1)[OFFSET(0)] id FROM
  (SELECT seller_id, gcid id, COUNT(*) n, MAX(d) l FROM pocday WHERE inw0 AND gcid IS NOT NULL GROUP BY 1,2) GROUP BY 1),
poc_gc3 AS (SELECT seller_id, ARRAY_AGG(id ORDER BY n DESC, l DESC LIMIT 1)[OFFSET(0)] id FROM
  (SELECT seller_id, gcid id, COUNT(*) n, MAX(d) l FROM pocday WHERE inw3 AND gcid IS NOT NULL GROUP BY 1,2) GROUP BY 1),
pocst AS (SELECT seller_id, ARRAY_AGG(STRUCT(ast,ist) ORDER BY d DESC LIMIT 1)[OFFSET(0)] r
  FROM pocday WHERE inw3 GROUP BY 1),
-- ROSTER (owner, 2026-12-14): the 'Team structure' sheet is the only list of current GCs and
-- their GMs. Anyone not on it has left the system; their sellers were redistributed to a current
-- GC or sent to hypercare, so for those sellers we take the CURRENT assignment. The GM is read
-- off the roster, never resolved separately, so a GC and their manager cannot disagree.
roster AS (SELECT * FROM UNNEST(__ROSTER__)),
curgc AS (SELECT seller_id, ARRAY_AGG(gcid ORDER BY d DESC LIMIT 1)[OFFSET(0)] id
  FROM pocsnap WHERE gcid IS NOT NULL AND d >= DATE_SUB(CURRENT_DATE(), INTERVAL 10 DAY) GROUP BY 1),
eff0 AS (
  SELECT m.seller_id,
    (st.r.ast='hit' AND NOT REGEXP_CONTAINS(LOWER(COALESCE(st.r.ist,'')), r'revival|hypercare|churn')
      AND g0.id IS NOT NULL AND g3.id IS NOT NULL AND g3.id<>g0.id) handed,
    g3.id w3_gc, gl.golive_gc_id gl_gc, gl.golive_gm_id gl_gm, c.id now_gc
  FROM mygl m LEFT JOIN gl ON gl.seller_id=m.seller_id
    LEFT JOIN poc_gc0 g0 ON g0.seller_id=m.seller_id LEFT JOIN poc_gc3 g3 ON g3.seller_id=m.seller_id
    LEFT JOIN pocst st ON st.seller_id=m.seller_id LEFT JOIN curgc c ON c.seller_id=m.seller_id),
eff_base AS (
  SELECT e.seller_id,
    CASE WHEN e.handed AND rw.gc_id IS NOT NULL THEN e.w3_gc
         WHEN rg.gc_id IS NOT NULL THEN e.gl_gc
         WHEN rn.gc_id IS NOT NULL THEN e.now_gc END gc_id,
    CASE WHEN e.handed AND rw.gc_id IS NOT NULL THEN rw.nm
         WHEN rg.gc_id IS NOT NULL THEN rg.nm
         WHEN rn.gc_id IS NOT NULL THEN rn.nm END gc_nm,
    CASE WHEN e.handed AND rw.gc_id IS NOT NULL THEN rw.gm
         WHEN rg.gc_id IS NOT NULL THEN rg.gm
         WHEN rn.gc_id IS NOT NULL THEN rn.gm END gm_nm,
    (e.handed AND rw.gc_id IS NOT NULL) gc_moved,
    (NOT (e.handed AND rw.gc_id IS NOT NULL) AND rg.gc_id IS NULL AND rn.gc_id IS NOT NULL) gc_redist,
    e.gl_gc prev_gc_id, e.gl_gm prev_gm_id
  FROM eff0 e
  LEFT JOIN roster rw ON rw.gc_id=e.w3_gc
  LEFT JOIN roster rg ON rg.gc_id=e.gl_gc
  LEFT JOIN roster rn ON rn.gc_id=e.now_gc),
-- GM = whom the OWNING GC reports to TODAY (owner, 2026-12-22): the seller stays with its W3 owner,
-- but that GC is shown under their current GM, not the GM the Team structure sheet had on 14 Dec.
-- One GM per GC -- the GM most of that GC's sellers sit under on the latest complete snapshot day
-- (today's rows can be partial) -- so a GC and their manager can never disagree. First run moved
-- Mohd Asif (42 of 42 sellers under Vipin Gautam; the sheet still said Mohammed Moin). Shown with
-- the roster's spelling when the GM is on it, else the users name; no snapshot row -> roster GM.
gcgm_now AS (
  SELECT gcid, ARRAY_AGG(gmid ORDER BY n DESC, gmid LIMIT 1)[OFFSET(0)] gmid FROM (
    SELECT gcid, gmid, COUNT(*) n FROM pocsnap
    WHERE d = (SELECT MAX(d) FROM pocsnap WHERE d < CURRENT_DATE()) AND gcid IS NOT NULL AND gmid IS NOT NULL
    GROUP BY 1,2) GROUP BY 1),
gmroster AS (SELECT * FROM UNNEST(__GMROSTER__)),
eff AS (
  SELECT b.* REPLACE(COALESCE(gr.nm,
           NULLIF(TRIM(CONCAT(COALESCE(gu.first_name,''),' ',COALESCE(gu.last_name,''))),''),
           b.gm_nm) AS gm_nm)
  FROM eff_base b
  LEFT JOIN gcgm_now g ON g.gcid=b.gc_id
  LEFT JOIN gmroster gr ON gr.gm_id=g.gmid
  LEFT JOIN nushop.users gu ON gu._id=g.gmid),
tasks AS (
  SELECT DISTINCT t.id, t.seller_id, t.type, t.sub_type, t.status, DATE(t.created_at,'Asia/Kolkata') cdate,
    -- GC / GM / KAE membership: see GC_IDS and the role constants above main() (owner, 2026-11-19)
    CASE WHEN t.assignee IN __GC_IDS__ THEN 'GC'
         WHEN LOWER(u.role) LIKE '%key-account-manager%' AND NOT REGEXP_CONTAINS(LOWER(CONCAT(COALESCE(u.first_name,''),' ',COALESCE(u.last_name,''))), r'\bbot\b|dummy|tech team|\btest') THEN 'KAM'
         WHEN REPLACE(LOWER(u.role),' ','') IN __GM_ROLES__ THEN 'GM'
         WHEN LOWER(u.role) LIKE '%account-manager%' THEN 'AM'
         WHEN LOWER(u.role) LIKE '%category-lead%' THEN 'CL'
         WHEN LOWER(u.role) LIKE '%finance-manager%' THEN 'FM'
         WHEN t.assignee IS NULL THEN 'Unassigned' ELSE 'Ops' END abkt,
    IF(t.type IN ('facebook_ad_account','business_manager','facebook_page','pixel','suspension',
       'access_management','access_management_google','payment','postpaid','shopdeck_postpaid','shopdeck_prepaid',
       'catalogue','campaign','create_assets','data_flow_mismatch','personal_facebook_account',
       'hit_seller_shipping_issues','leadership_support_escalation','account_dashboard','seller_request_google'),1,0) is_block
  FROM nushop.workboard_tasks t LEFT JOIN nushop.users u ON t.assignee=u._id
  -- UTC bounds first: they match PARTITION BY DATE(created_at) and prune. The IST
  -- pair below is what actually defines the window; it cannot prune on its own.
  WHERE DATE(t.created_at) >= DATE_SUB(CURRENT_DATE(), INTERVAL 201 DAY)
    AND DATE(t.created_at) <= DATE_ADD(CURRENT_DATE(), INTERVAL 1 DAY)
    AND DATE(t.created_at,'Asia/Kolkata') >= DATE_SUB(CURRENT_DATE('Asia/Kolkata'), INTERVAL 200 DAY)
    AND DATE(t.created_at,'Asia/Kolkata') <= CURRENT_DATE('Asia/Kolkata')
),
open_t AS (
  SELECT t.seller_id, t.sub_type, t.status, t.abkt, t.is_block,
    DATE_DIFF(CURRENT_DATE(), t.cdate, DAY) age, IF(t.status='pending',0,1) pri
  FROM mygl m JOIN tasks t ON t.seller_id=m.seller_id
  WHERE t.status!='completed' AND t.cdate >= DATE_SUB(m.gd, INTERVAL 14 DAY)
),
tx AS (
  SELECT seller_id,
    STRING_AGG(IF(is_block=1, CONCAT(sub_type,'|',status,'|',abkt,'|',CAST(age AS STRING)), NULL), ';' ORDER BY pri, age LIMIT 5) ops,
    SUM(is_block) n_block, SUM(IF(is_block=1 AND status='pending',1,0)) n_block_pending,
    COUNT(*) n_all
  FROM open_t GROUP BY seller_id
),
-- GC calls TO the seller from go-live onward (card 10084's dump, reduced to the two branches that
-- carry the volume: the callee's phone resolved through userprofiles, and an entity_id that is
-- itself a seller id). 180 days of exotel keeps this at ~3s; older cohorts under-count and the
-- tab says so.
craw AS (
  SELECT ec.entity_id, ecd.call_to, ecd.call_from, ecd.created_at, ecd.duration, ecd.sid
  FROM nushop.exotel_calls ec
  JOIN nushop.exotel_call_details ecd ON ec.exotel_call_sid = ecd.sid
  WHERE ec.created_at  >= TIMESTAMP(DATE_SUB(CURRENT_DATE(), INTERVAL 180 DAY))
    AND ecd.created_at >= TIMESTAMP(DATE_SUB(CURRENT_DATE(), INTERVAL 180 DAY))),
-- A call can match its seller BOTH ways (callee phone and entity_id); 13% of rows did on
-- 2026-10-21, so every count below is DISTINCT on the Exotel call sid.
cbysel AS (
  SELECT up2.user_id seller_id, r.sid, r.call_from, r.created_at, r.duration
  FROM craw r JOIN nushop.userprofiles up2
    ON ABS(SAFE_CAST(up2.contact_number AS FLOAT64)) = SAFE_CAST(r.call_to AS FLOAT64)
  UNION ALL
  SELECT r.entity_id, r.sid, r.call_from, r.created_at, r.duration FROM craw r
  WHERE REGEXP_CONTAINS(r.entity_id, r'^[a-f0-9]{24}$')),
-- GC calls only (owner, 2026-10-21): the caller is resolved from the call_from phone through
-- userprofiles -> users.role, as card 11230 does. Of calls to these sellers, GCs placed 60%,
-- KAMs 23%, admins/growth leads 7%, and 8.5% came from seller/other numbers.
gc_phones AS (
  SELECT DISTINCT ABS(SAFE_CAST(up.contact_number AS FLOAT64)) ph
  FROM nushop.userprofiles up JOIN nushop.users u ON u._id = up.user_id
  WHERE (u._id IN __GC_IDS__)
    AND SAFE_CAST(up.contact_number AS FLOAT64) IS NOT NULL),
-- Last spend date: the last day with Rs 100+ marketing spend (same floor as go_live above, so a
-- few rupees of trailing spend cannot move it). Owner, 2026-10-21: calls are now judged AFTER this
-- date -- did we chase the seller once they stopped -- plus the last 7 full days.
lastsp AS (
  SELECT m.seller_id, MAX(d.spend_date) last_spend
  FROM mygl m JOIN daily_spend d ON d.seller_id = m.seller_id
  WHERE d.marketing_spend >= 100 GROUP BY 1),
calls AS (
  SELECT m.seller_id, COUNT(DISTINCT b.sid) n_calls, COUNT(DISTINCT IF(b.duration>0, b.sid, NULL)) n_conn,
    COUNT(DISTINCT IF(DATE(b.created_at,'Asia/Kolkata') > ls.last_spend, b.sid, NULL)) n_att_after,
    COUNT(DISTINCT IF(DATE(b.created_at,'Asia/Kolkata') > ls.last_spend AND b.duration>0, b.sid, NULL)) n_conn_after,
    COUNT(DISTINCT IF(DATE(b.created_at,'Asia/Kolkata') BETWEEN DATE_SUB(CURRENT_DATE('Asia/Kolkata'), INTERVAL 7 DAY)
                                                  AND DATE_SUB(CURRENT_DATE('Asia/Kolkata'), INTERVAL 1 DAY), b.sid, NULL)) n_att_7d,
    COUNT(DISTINCT IF(DATE(b.created_at,'Asia/Kolkata') BETWEEN DATE_SUB(CURRENT_DATE('Asia/Kolkata'), INTERVAL 7 DAY)
                                                  AND DATE_SUB(CURRENT_DATE('Asia/Kolkata'), INTERVAL 1 DAY) AND b.duration>0, b.sid, NULL)) n_conn_7d
  FROM mygl m JOIN cbysel b ON b.seller_id = m.seller_id
  JOIN gc_phones g ON g.ph = SAFE_CAST(b.call_from AS FLOAT64)
  LEFT JOIN lastsp ls ON ls.seller_id = m.seller_id
  WHERE DATE(b.created_at,'Asia/Kolkata') >= m.gd
  GROUP BY 1),
spend AS (
  SELECT m.seller_id, SUM(v.marketing_spend) lifetime_spend
  FROM mygl m JOIN nushop.gc_view_3 v ON v.seller_id = m.seller_id
  GROUP BY 1),
-- Churn request (owner, 2026-12-22). nushop.sellers keeps saying hit/kickstarter until the AM closes
-- the account, so a seller who has asked to leave looked live (6afd72e85c8e3aba378e75b8: close-account
-- request raised 11 Dec, re-raised 21 Dec, still pending with the AM). Latest request from go-live on;
-- pending = in process, completed = FnF settled; 'closed' = the request was dropped, so not flagged.
churnreq AS (
  SELECT t.seller_id, ARRAY_AGG(STRUCT(t.status, t.cdate) ORDER BY t.cdate DESC, t.status='pending' DESC LIMIT 1)[OFFSET(0)] c
  FROM mygl m JOIN tasks t ON t.seller_id=m.seller_id
  WHERE (t.sub_type='close_account_churn_request_fnf_settlement'
         OR t.type IN ('gc_seller_requested_churn','gm_seller_requested_churn','kam_seller_requested_churn'))
    AND t.cdate >= m.gd
  GROUP BY 1),
-- Meta daily budget set today, as card 17671 computes it: campaign budgets + ad-set budgets of the same
-- campaign, lowest-cost (no-cap) bidding only, ad accounts with Rs100+ spend in the last 30 days, at
-- the latest hourly snapshot (IST :00 = UTC :30). UTC today only: the refresh runs after 05:30 IST.
valid_aa AS (
  SELECT facebook_ad_account_id FROM `fb_marketings.fb_marketing_insights`
  WHERE DATE(spend_date) BETWEEN CURRENT_DATE('Asia/Kolkata') - 30 AND CURRENT_DATE('Asia/Kolkata') AND breakdown_key IS NULL
  GROUP BY 1 HAVING SUM(spend) >= 100),
bud_c AS (
  SELECT seller_id, scheduled_hour h, CAST(campaign_id AS STRING) campaign_id, SUM(daily_budget)/100 budget
  FROM `fb_marketings.fb_campaign_budgets`
  WHERE DATE(scheduled_hour) = CURRENT_DATE() AND EXTRACT(MINUTE FROM scheduled_hour) = 30
    AND (bid_strategy = 'LOWEST_COST_WITHOUT_CAP' OR bid_strategy IS NULL)
    AND facebook_ad_account_id IN (SELECT facebook_ad_account_id FROM valid_aa)
  GROUP BY 1,2,3),
bud_a AS (
  SELECT seller_id, scheduled_hour h, CAST(campaign_id AS STRING) campaign_id, SUM(daily_budget)/100 budget
  FROM `fb_marketings.fb_campaign_adsets_budget`
  WHERE DATE(scheduled_hour) = CURRENT_DATE() AND EXTRACT(MINUTE FROM scheduled_hour) = 30
    AND (bid_strategy = 'LOWEST_COST_WITHOUT_CAP' OR bid_strategy IS NULL)
    AND facebook_ad_account_id IN (SELECT facebook_ad_account_id FROM valid_aa)
  GROUP BY 1,2,3),
bud_h AS (SELECT c.seller_id, c.h, SUM(c.budget) + COALESCE(SUM(a.budget),0) budget
  FROM bud_c c LEFT JOIN bud_a a USING(seller_id, h, campaign_id) GROUP BY 1,2),
budget AS (SELECT seller_id, ARRAY_AGG(STRUCT(budget, h) ORDER BY h DESC LIMIT 1)[OFFSET(0)] b FROM bud_h GROUP BY 1),
-- Remaining ad-account balance (card 3539): latest snapshot per ad account; only PREPAID accounts
-- (funding_source_details_type = 20) hold a balance -- for card / credit-line accounts it is a bill.
adbal AS (
  SELECT seller_id,
    SUM(IF(funding_source_details_type=20, balance, NULL)) prepaid_bal,
    COUNTIF(funding_source_details_type=20) n_prepaid,
    STRING_AGG(DISTINCT IF(funding_source_details_type=20, NULL, funding_source_type)) other_fund
  FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY seller_id, facebook_ad_account_id ORDER BY created_at DESC) rn
        FROM `fb_marketings.fb_ad_accounts_balances` WHERE DATE(created_at) >= CURRENT_DATE() - 1)
  WHERE rn = 1 GROUP BY 1),
sos AS (SELECT m.seller_id, COUNT(*) n_sos, SUBSTR(ANY_VALUE(r.comment),0,110) sos_text
  FROM mygl m JOIN nushop.seller_app_requests r ON r.seller_id=m.seller_id
  WHERE r.request_type IN ('sos','leadership_escalation')
    AND DATE(r.created_at) >= DATE_SUB(CURRENT_DATE(), INTERVAL 200 DAY)
    AND DATE(r.created_at) >= DATE_SUB(m.gd, INTERVAL 14 DAY)
  GROUP BY 1)
SELECT m.seller_id,
  COALESCE(NULLIF(TRIM(sel.display_name),''),
           NULLIF(TRIM(CONCAT(COALESCE(sel.first_name,''),' ',COALESCE(sel.last_name,''))),'')) seller_name,
  -- owner_*, not golive_*: the GC/GM the W3 outcome counts against. That is the go-live pair
  -- unless the seller was handed to another core GC between W0 and W3 (see the W3 OWNER block).
  eff.gc_nm owner_gc, eff.gm_nm owner_gm,
  -- the go-live pair is kept too: the roster names the GC that handed a seller over, and the
  -- pre-live tab still attributes its call to the GC who took the seller live, not the W3 owner.
  NULLIF(TRIM(CONCAT(COALESCE(u3.first_name,''),' ',COALESCE(u3.last_name,''))),'') golive_gc,
  NULLIF(TRIM(CONCAT(COALESCE(u4.first_name,''),' ',COALESCE(u4.last_name,''))),'') golive_gm,
  IF(eff.gc_moved,1,0) gc_moved, IF(eff.gc_redist,1,0) gc_redist,
  COALESCE(tx.n_block,0) n_open, COALESCE(tx.n_block_pending,0) n_pending, COALESCE(tx.ops,'') ops,
  COALESCE(tx.n_all,0) n_all,
  COALESCE(sos.n_sos,0) n_sos, COALESCE(sos.sos_text,'') sos_text,
  COALESCE(calls.n_calls,0) n_calls, COALESCE(calls.n_conn,0) n_conn,
  CAST(ROUND(COALESCE(spend.lifetime_spend,0)) AS INT64) lifetime_spend,
  FORMAT_DATE('%Y-%m-%d', lastsp.last_spend) last_spend,
  COALESCE(calls.n_att_after,0) n_att_after, COALESCE(calls.n_conn_after,0) n_conn_after,
  COALESCE(calls.n_att_7d,0) n_att_7d, COALESCE(calls.n_conn_7d,0) n_conn_7d,
  COALESCE(sel.seller_account_status,'') account_status, COALESCE(sel.seller_internal_status,'') internal_status,
  CAST(ROUND(budget.b.budget) AS INT64) daily_budget, FORMAT_TIMESTAMP('%H:%M', budget.b.h, 'Asia/Kolkata') budget_at,
  CAST(ROUND(adbal.prepaid_bal) AS INT64) prepaid_bal, COALESCE(adbal.n_prepaid,0) n_prepaid, COALESCE(adbal.other_fund,'') other_fund,
  IF(churnreq.c.status IN ('pending','completed'), CONCAT(churnreq.c.status,'|',FORMAT_DATE('%Y-%m-%d',churnreq.c.cdate)), '') churn_req
FROM mygl m
LEFT JOIN eff ON eff.seller_id=m.seller_id
LEFT JOIN nushop.sellers sel ON sel._id=m.seller_id
LEFT JOIN nushop.users u3 ON eff.prev_gc_id=u3._id
LEFT JOIN nushop.users u4 ON eff.prev_gm_id=u4._id
LEFT JOIN tx ON tx.seller_id=m.seller_id
LEFT JOIN sos ON sos.seller_id=m.seller_id
LEFT JOIN calls ON calls.seller_id=m.seller_id
LEFT JOIN spend ON spend.seller_id=m.seller_id
LEFT JOIN lastsp ON lastsp.seller_id=m.seller_id
LEFT JOIN churnreq ON churnreq.seller_id=m.seller_id
LEFT JOIN budget ON budget.seller_id=m.seller_id
LEFT JOIN adbal ON adbal.seller_id=m.seller_id
ORDER BY m.seller_id
"""


def parse_gcgms(csv_text):
    """names[] + compact rows:
    [seller, gcIdx, gmIdx, nBlock, nBlockPending, ops, nSos, sosText, nAll, sellerName,
     nCalls, nConnected, lifetimeSpend, lastSpend 'YYYY-MM-DD' or '',
     attAfterLastSpend, connAfterLastSpend, att7d, conn7d, accountStatus, internalStatus,
     goliveGcIdx, gcMoved, goliveGmIdx, gcRedistributed,
     dailyBudget|None, budgetAt 'HH:MM' IST, prepaidBalance|None, nPrepaidAccounts, otherFunding,
     churnRequest 'pending|YYYY-MM-DD' / 'completed|YYYY-MM-DD' / '']
    gcIdx = gmIdx = -1 is a go-live with no owning GC on the roster (shown as "No current GC").
    The two statuses are nushop.sellers' seller_account_status / seller_internal_status today.
    gcMoved=1 means the W3 owner is not the go-live GC (internal handover between W0 and W3).
    gcIdx/gmIdx are always the OWNER -- the pair the retention counts against -- so nothing
    downstream has to know about the handover; goliveGcIdx/goliveGmIdx keep the pair that took
    the seller live, which is what the pre-live tab attributes its call to. gcRedistributed=1
    means the go-live GC has left the roster entirely, so the seller counts for whoever holds
    them today."""
    rows = list(csvmod.DictReader(io.StringIO(csv_text)))
    names, nidx, out = [], {}, []

    def ni(x):
        x = (x or "").strip()
        if not x:
            return -1
        if x not in nidx:
            nidx[x] = len(names); names.append(x)
        return nidx[x]

    for r in rows:
        gc, gm = ni(r.get("owner_gc")), ni(r.get("owner_gm"))
        glgc, glgm = ni(r.get("golive_gc")), ni(r.get("golive_gm"))
        def gn(k):                        # int or None (blank = no data)
            v = (r.get(k) or "").strip()
            try:
                return int(float(v)) if v else None
            except ValueError:
                return None
        def gi(k):
            try:
                return int(float(r.get(k) or 0))
            except ValueError:
                return 0
        out.append([r["seller_id"], gc, gm, gi("n_open"), gi("n_pending"),
                    (r.get("ops") or "")[:400], gi("n_sos"), (r.get("sos_text") or "")[:110], gi("n_all"),
                    (r.get("seller_name") or "")[:60],
                    gi("n_calls"), gi("n_conn"), gi("lifetime_spend"),
                    (r.get("last_spend") or "").strip(),
                    gi("n_att_after"), gi("n_conn_after"), gi("n_att_7d"), gi("n_conn_7d"),
                    (r.get("account_status") or "").strip(), (r.get("internal_status") or "").strip(),
                    glgc, gi("gc_moved"), glgm, gi("gc_redist"),
                    gn("daily_budget"), (r.get("budget_at") or "").strip(), gn("prepaid_bal"), gi("n_prepaid"),
                    (r.get("other_fund") or "").strip()[:40], (r.get("churn_req") or "").strip()])
    return {"names": names, "rows": out}


# Go-lives and unassignments per (ISO week, role, person) — point-in-time GC/GM (card 12438).
UNASSIGN_SQL = r"""
WITH
total_spend AS (
  SELECT seller_id, DATE(date) spend_date, spend/1.18 spend FROM `nushop.marketing_spends`
    WHERE DATE(date) >= DATE_SUB(CURRENT_DATE(),INTERVAL 9000 DAY) AND DATE(date) <= DATE_SUB(CURRENT_DATE(),INTERVAL 2 DAY) AND marketing_channel!='whatsapp'
  UNION ALL SELECT seller_id, spend_date, spend FROM `nushop.google_marketing_insights_master` WHERE breakdown_key IS NULL AND spend_date >= DATE_SUB(CURRENT_DATE(),INTERVAL 1 DAY)
  UNION ALL SELECT seller_id, DATE(spend_date,"Asia/Kolkata"), spend FROM `fb_marketings.fb_marketing_insights` WHERE breakdown_key IS NULL AND DATE(spend_date) >= DATE_SUB(CURRENT_DATE(),INTERVAL 2 DAY) AND DATE(spend_date,"Asia/Kolkata") >= DATE_SUB(CURRENT_DATE(),INTERVAL 1 DAY)
),
daily_spend AS (SELECT seller_id, spend_date, SUM(spend) marketing_spend FROM total_spend GROUP BY 1,2),
go_live AS (SELECT seller_id, MIN(spend_date) go_live_date FROM daily_spend WHERE marketing_spend>=100 GROUP BY 1),
sellers AS (SELECT * FROM go_live WHERE go_live_date >= DATE '2026-01-01'),
unassign AS (
  SELECT seller_id, id revival_task_id, DATE(created_at,'Asia/Kolkata') unassignment_date,
    ROW_NUMBER() OVER (PARTITION BY seller_id ORDER BY created_at) cycle_no
  FROM nushop.workboard_tasks
  WHERE type='seller_revival' AND sub_type='seller_revival_primary_task' AND DATE(created_at,'Asia/Kolkata') <= CURRENT_DATE()),
ev AS (SELECT DISTINCT seller_id, CASE WHEN subcategory LIKE '%growth_consultant%' THEN 'GC' ELSE 'GM' END role,
   IF(REGEXP_CONTAINS(initial_value,r'^[0-9a-f]{24}$'),initial_value,NULL) prev_id,
   IF(REGEXP_CONTAINS(final_value,r'^[0-9a-f]{24}$'),final_value,NULL) new_id, createdat
  FROM nushop.changeslogs WHERE DATE(createdat) >= DATE '2025-07-01' AND createdat >= TIMESTAMP('2025-07-01')
    AND (subcategory LIKE '%growth_consultant%' OR subcategory LIKE '%growth_manager%') AND seller_id IN (SELECT seller_id FROM sellers)),
ev2 AS (SELECT * FROM ev WHERE prev_id IS NOT NULL OR new_id IS NOT NULL),
cutoffs AS (
  SELECT seller_id, 'GOLIVE' evt, CAST(NULL AS STRING) revival_task_id, go_live_date evt_date,
    TIMESTAMP(go_live_date,'Asia/Kolkata') cutoff, TIMESTAMP(DATE_ADD(go_live_date,INTERVAL 1 DAY),'Asia/Kolkata') grace_end
  FROM sellers
  UNION ALL
  SELECT u.seller_id,'UNASSIGN',u.revival_task_id,u.unassignment_date,
    TIMESTAMP(u.unassignment_date,'Asia/Kolkata'), TIMESTAMP(u.unassignment_date,'Asia/Kolkata')
  FROM unassign u JOIN sellers s USING (seller_id)),
ce AS (SELECT CONCAT(c.evt,'|',c.seller_id,'|',IFNULL(c.revival_task_id,'')) evt_key, c.cutoff, c.grace_end, e.role, e.prev_id, e.new_id, e.createdat
  FROM cutoffs c JOIN ev2 e USING (seller_id)),
b AS (SELECT evt_key, role, new_id person_id FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY evt_key,role ORDER BY createdat DESC, new_id IS NULL) rn FROM ce WHERE createdat<cutoff) WHERE rn=1),
b_held AS (SELECT evt_key, role, new_id person_id FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY evt_key,role ORDER BY createdat DESC) rn FROM ce WHERE createdat<cutoff AND new_id IS NOT NULL) WHERE rn=1),
a AS (SELECT evt_key, role, COALESCE(prev_id, IF(createdat<grace_end,new_id,NULL)) person_id FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY evt_key,role ORDER BY createdat ASC, prev_id IS NULL) rn FROM ce WHERE createdat>=cutoff) WHERE rn=1),
resolved AS (SELECT k.evt_key, k.role, COALESCE(b.person_id, IF(b.evt_key IS NULL, a.person_id, NULL), bh.person_id) person_id
  FROM (SELECT DISTINCT evt_key, role FROM ce UNION DISTINCT SELECT CONCAT(evt,'|',seller_id,'|',IFNULL(revival_task_id,'')), r FROM cutoffs CROSS JOIN UNNEST(['GC','GM']) r) k
  LEFT JOIN b USING (evt_key,role) LEFT JOIN b_held bh USING (evt_key,role) LEFT JOIN a USING (evt_key,role)),
golive_ev AS (
  SELECT s.seller_id, s.go_live_date evt_date, 'golive' kind, gc.person_id gc_id, gm.person_id gm_id
  FROM sellers s
  LEFT JOIN resolved gc ON gc.evt_key=CONCAT('GOLIVE|',s.seller_id,'|') AND gc.role='GC'
  LEFT JOIN resolved gm ON gm.evt_key=CONCAT('GOLIVE|',s.seller_id,'|') AND gm.role='GM'),
unassign_ev AS (
  SELECT u.seller_id, u.unassignment_date evt_date, 'unassign' kind, gc.person_id gc_id, gm.person_id gm_id
  FROM unassign u JOIN sellers s USING (seller_id)
  LEFT JOIN resolved gc ON gc.evt_key=CONCAT('UNASSIGN|',u.seller_id,'|',u.revival_task_id) AND gc.role='GC'
  LEFT JOIN resolved gm ON gm.evt_key=CONCAT('UNASSIGN|',u.seller_id,'|',u.revival_task_id) AND gm.role='GM'),
allev AS (SELECT * FROM golive_ev UNION ALL SELECT * FROM unassign_ev),
long AS (
  SELECT FORMAT_DATE('%G-W%V', evt_date) year_week, kind, 'GC' role, gc_id person_id FROM allev
  UNION ALL
  SELECT FORMAT_DATE('%G-W%V', evt_date), kind, 'GM', gm_id FROM allev)
SELECT l.year_week, l.role, l.kind,
  COALESCE(NULLIF(TRIM(CONCAT(COALESCE(u.first_name,''),' ',COALESCE(u.last_name,''))),''),'(unattributed)') person,
  COUNT(*) n
FROM long l LEFT JOIN nushop.users u ON u._id=l.person_id
GROUP BY 1,2,3,4 ORDER BY 1,2,3,4
"""


def parse_unassign(csv_text):
    rows = list(csvmod.DictReader(io.StringIO(csv_text)))
    names, nidx, out = [], {}, []

    def ni(x):
        x = (x or "").strip() or "(unattributed)"
        if x not in nidx:
            nidx[x] = len(names); names.append(x)
        return nidx[x]

    for r in rows:
        try: n = int(float(r.get("n") or 0))
        except ValueError: n = 0
        out.append([r["year_week"], r["role"], r["kind"], ni(r["person"]), n])
    return {"names": names, "rows": out}


# Actual underlying metrics per go-live ISO week (RTO rate, spend/GMV) — the two
# "actual metric" rows under the reason matrix. These are NOT % of go-lives.
WEEKACT_SQL = r"""
WITH
-- Late ramp. A seller already spending on HIT long before their first >Rs1000 week never
-- "went live" that week; they just crossed a line. Measured 2026-W36..W49: 3,328 of 3,349
-- go-lives cleared Rs1000 within one ISO week of their first Rs100 week, 21 took two to four,
-- and 8 took longer. Those 8 land in a cohort months after they started, and -- because the
-- GC/GM cutoff below is the first Rs100 DAY, not the Rs1000 week -- they are credited to
-- whoever held them back then. Example: ZUNASIKA (699c16f724d180a241b2e5a3), a seller since
-- Feb 2026 spending Rs50-850 a week from June, first Rs1000 week 2026-W45, GM attributed to
-- the Mar-2026 holder though the account moved on in Sep. Four ISO weeks is the cut: it keeps
-- every plausible slow first month and drops only the 8.
late_ramp AS (
  SELECT seller_id FROM nushop.gc_view_3 WHERE team_mapping='HIT' GROUP BY 1
  HAVING DATE_DIFF(MIN(IF(marketing_spend>1000,start_date,NULL)),
                   MIN(IF(marketing_spend>=100,start_date,NULL)), ISOWEEK) > 4
),
golive AS (
  SELECT seller_id, MIN(start_date) gd, FORMAT_DATE('%G-W%V', MIN(start_date)) gw
  FROM nushop.gc_view_3 WHERE marketing_spend>1000 AND team_mapping='HIT' AND seller_id NOT IN (SELECT seller_id FROM late_ramp) GROUP BY 1
  HAVING MIN(start_date) >= DATE '2025-10-06'),
gdate AS (SELECT gw, MIN(gd) gd FROM golive GROUP BY 1),
sw AS (
  SELECT g.seller_id, g.gw,
    SUM(IF(DATE_DIFF(v.start_date,g.gd,ISOWEEK) BETWEEN 0 AND 3, v.rtos,0)) rto03,
    SUM(IF(DATE_DIFF(v.start_date,g.gd,ISOWEEK) BETWEEN 0 AND 3, v.total_orders,0)) ord03
  FROM golive g JOIN nushop.gc_view_3 v ON v.seller_id=g.seller_id GROUP BY 1,2),
o AS (
  SELECT g.seller_id,
    SUM(oi.selling_price*oi.quantity+oi.cod_charge+oi.delivery_fees-oi.total_discount) gmv02
  FROM golive g JOIN nushop.orderitems oi ON oi.seller_id=g.seller_id
  WHERE DATE(oi.createdat)>=DATE '2025-09-30' AND DATE(oi.createdat,'Asia/Kolkata')>=DATE '2025-10-01'
    AND oi.seller_last_status NOT IN ('initiated','enqueued','invalid') AND oi.awb_no!='None' AND oi.in_house_status!='awb_expired'
    AND DATE_DIFF(DATE(oi.createdat,'Asia/Kolkata'),g.gd,ISOWEEK) BETWEEN 0 AND 2 GROUP BY 1),
-- Fulfilment legs over W0-W2 shipments, from card 12211's definitions.
--   LABEL LAG  = order placed -> AWB generated. The seller's own leg, and the one that
--                tracks W3: within a size band, sellers at ~0.04d retain 54.3% and those
--                at ~2.4d retain 36.4%.
--   D0 / D1    = AWB generated -> picked up. The COURIER's leg. Included as a fulfilment
--                metric only -- it does NOT survive a control for seller size (it even
--                inverts for mid and large sellers), so it is not a W3 driver.
-- tpl_master_data is partitioned on DATE(created_at) and carries seller_id, so this
-- rides along with the orderitems scan already being paid for above.
ship AS (
  SELECT g.seller_id,
    COUNT(DISTINCT t.awb_no) awbs,
    COUNT(DISTINCT IF(DATE(t.pickup_date)<=DATE(t.created_at),   t.awb_no, NULL)) d0,
    COUNT(DISTINCT IF(DATE(t.pickup_date)<=DATE(t.created_at)+1, t.awb_no, NULL)) d0d1,
    COUNT(DISTINCT IF(t.pickup_date IS NULL, t.awb_no, NULL)) unpicked,
    AVG(DATE_DIFF(DATE(t.created_at,'Asia/Kolkata'), DATE(oi.createdat,'Asia/Kolkata'), DAY)) label_lag
  FROM golive g
  JOIN nushop.orderitems oi ON oi.seller_id=g.seller_id
  JOIN nushop.tpl_master_data t ON t.awb_no=oi.awb_no
  WHERE DATE(oi.createdat)>=DATE '2025-09-30' AND DATE(oi.createdat,'Asia/Kolkata')>=DATE '2025-10-01'
    AND DATE(t.created_at)>=DATE '2025-10-01'
    AND oi.seller_last_status NOT IN ('initiated','enqueued','invalid','cancelled','cancel_initiated')
    AND oi.awb_no!='None' AND COALESCE(t.clickpost_unified_status,'')!='Cancelled'
    AND DATE_DIFF(DATE(oi.createdat,'Asia/Kolkata'),g.gd,ISOWEEK) BETWEEN 0 AND 2
  GROUP BY 1),
f AS (
  SELECT g.seller_id, SUM(fb.spend) fb02
  FROM golive g JOIN fb_marketings.fb_marketing_insights fb ON fb.seller_id=g.seller_id
  WHERE fb.breakdown_key IS NULL AND DATE(fb.spend_date)>=DATE '2025-09-30'
    AND DATE(fb.spend_date,'Asia/Kolkata')>=DATE '2025-10-01'
    AND DATE_DIFF(DATE(fb.spend_date,'Asia/Kolkata'),g.gd,ISOWEEK) BETWEEN 0 AND 2 GROUP BY 1),
s AS (
  SELECT sw.gw, sw.seller_id, SAFE_DIVIDE(sw.rto03,sw.ord03) rto_rate, sw.rto03, sw.ord03,
    SAFE_DIVIDE(f.fb02,o.gmv02) sgmv, f.fb02, o.gmv02,
    ship.label_lag,
    SAFE_DIVIDE(ship.d0,   ship.awbs) d0_rate,
    SAFE_DIVIDE(ship.d0d1, ship.awbs) d0d1_rate,
    SAFE_DIVIDE(ship.unpicked, ship.awbs) unpicked_rate,
    ship.awbs,
    gdate.gd
  FROM sw LEFT JOIN o USING(seller_id) LEFT JOIN f USING(seller_id)
          LEFT JOIN ship USING(seller_id) LEFT JOIN gdate ON gdate.gw = sw.gw)
SELECT gw AS year_week,
  COUNT(*) n,
  DATE_DIFF(CURRENT_DATE(), DATE_TRUNC(MIN(gd),ISOWEEK), WEEK) weeks_elapsed,
  ROUND(100*APPROX_QUANTILES(rto_rate,2)[OFFSET(1)],1) rto_median,
  ROUND(100*SAFE_DIVIDE(SUM(rto03),SUM(ord03)),1) rto_agg,
  ROUND(APPROX_QUANTILES(sgmv,2)[OFFSET(1)],3) sgmv_median,
  ROUND(SAFE_DIVIDE(SUM(fb02),SUM(gmv02)),3) sgmv_agg,
  IF(DATE_DIFF(CURRENT_DATE(), DATE_TRUNC(MIN(gd),ISOWEEK), WEEK)>3, ROUND(APPROX_QUANTILES(label_lag,2)[OFFSET(1)],2), NULL) label_lag_median,
  IF(DATE_DIFF(CURRENT_DATE(), DATE_TRUNC(MIN(gd),ISOWEEK), WEEK)>3, ROUND(SAFE_DIVIDE(SUM(label_lag*awbs),SUM(awbs)),2), NULL) label_lag_agg,
  IF(DATE_DIFF(CURRENT_DATE(), DATE_TRUNC(MIN(gd),ISOWEEK), WEEK)>3, ROUND(100*APPROX_QUANTILES(d0_rate,2)[OFFSET(1)],1), NULL) d0_median,
  IF(DATE_DIFF(CURRENT_DATE(), DATE_TRUNC(MIN(gd),ISOWEEK), WEEK)>3, ROUND(100*APPROX_QUANTILES(d0d1_rate,2)[OFFSET(1)],1), NULL) d0d1_median,
  IF(DATE_DIFF(CURRENT_DATE(), DATE_TRUNC(MIN(gd),ISOWEEK), WEEK)>3, ROUND(100*SAFE_DIVIDE(SUM(d0d1_rate*awbs),SUM(awbs)),1), NULL) d0d1_agg,
  IF(DATE_DIFF(CURRENT_DATE(), DATE_TRUNC(MIN(gd),ISOWEEK), WEEK)>3, ROUND(100*APPROX_QUANTILES(unpicked_rate,2)[OFFSET(1)],1), NULL) unpicked_median,
  CAST(SUM(awbs) AS INT64) awbs
FROM s GROUP BY gw ORDER BY gw
"""


def parse_weekact(csv_text):
    out = {}
    for r in csvmod.DictReader(io.StringIO(csv_text)):
        def f(k):
            try:
                v = r.get(k)
                return float(v) if v not in ("", None) else None
            except ValueError:
                return None
        try:
            n = int(float(r.get("n") or 0))
        except ValueError:
            n = 0
        if n < 5:              # skip trivially small weeks
            continue
        out[r["year_week"]] = {"rto": f("rto_median"), "rtoAgg": f("rto_agg"),
                               "sgmv": f("sgmv_median"), "sgmvAgg": f("sgmv_agg"),
                               "lag": f("label_lag_median"), "lagAgg": f("label_lag_agg"),
                               "d0": f("d0_median"), "d0d1": f("d0d1_median"),
                               "d0d1Agg": f("d0d1_agg"), "unpicked": f("unpicked_median"),
                               "awbs": f("awbs"), "n": n}
    return out


# Task SLA adherence by creation day / task type / assignee, for GC and KAM.
# Anchored on CREATION date because the SLA clock starts there, which also lets a
# task that was never completed and is now past SLA count as a breach ("stuck")
# rather than vanishing from the denominator the way a completion-date view does.
TASKSLA_SQL = r"""
WITH base AS (
  SELECT t.id, t.seller_id, t.type, t.sub_type, t.title, t.status AS task_status,
    t.assignee,
    t.created_at, t.completed_at, t.sla_in_min, t.completion_date,
    DATE(t.created_at,'Asia/Kolkata') AS cd,
    REGEXP_REPLACE(TRIM(CONCAT(COALESCE(u.first_name,''),' ',COALESCE(u.last_name,''))),r'\s+',' ') AS nm,
    LOWER(TRIM(u.email)) AS em,
    CASE WHEN u._id IN __GC_IDS__   THEN 'GC'
         WHEN LOWER(u.role) LIKE '%key-account-manager%' AND NOT REGEXP_CONTAINS(LOWER(CONCAT(COALESCE(u.first_name,''),' ',COALESCE(u.last_name,''))), r'\bbot\b|dummy|tech team|\btest') THEN 'KAM' END AS role
  FROM nushop.workboard_tasks t
  JOIN nushop.sellers s ON t.seller_id = s._id AND s.seller_account_status='hit' AND s.user_type='seller'
  LEFT JOIN nushop.users u ON t.assignee = u._id
  -- workboard_tasks is PARTITION BY DATE(created_at) with require_partition_filter.
  -- The IST predicate below does NOT match that partition expression, so on its own
  -- it scans every partition (~23 GB, which blew the daily quota). These two UTC
  -- bounds match it exactly and prune; they are a day wider so the IST window is
  -- always fully contained.
  WHERE DATE(t.created_at) >= DATE_SUB(CURRENT_DATE(), INTERVAL 91 DAY)
    AND DATE(t.created_at) <= DATE_ADD(CURRENT_DATE(), INTERVAL 1 DAY)
    AND DATE(t.created_at,'Asia/Kolkata') >= DATE_SUB(CURRENT_DATE('Asia/Kolkata'), INTERVAL 90 DAY)
    AND DATE(t.created_at,'Asia/Kolkata') <= CURRENT_DATE('Asia/Kolkata')
),
labelled AS (
  SELECT *, CASE
    -- Callback follows card 11230 exactly: seller-REQUESTED scheduled callbacks only.
    -- The 68 schedule_call tasks in 31 days without that title (1.1%) drop out, as they
    -- do in the card. hits-tracker.xyz already reads 11230, so this aligns the two.
    WHEN role='GC' AND type='callback' AND sub_type='schedule_call'
         AND title LIKE '%Seller Requested Callback at%'                             THEN 'Callback'
    WHEN role='GC' AND type='callback' AND sub_type='early_retention_call'           THEN 'Retention Call'
    WHEN role='GC' AND type='seller_callback_management'
         AND sub_type != 'seller_callback_overdue_sub_task'                             THEN 'Seller Callback'
    WHEN role='GC' AND type='troubleshoot_action' AND sub_type='troubleshoot_sop'    THEN 'TS SOP Call'
    WHEN role='GC' AND type='seller_poc_handover'                                    THEN 'POC Handover'
    WHEN role='GC' AND type='other_request' AND title LIKE '[Post-call]%'            THEN 'Commitment Task'
    -- 1-5K alert tasks (owner, 2026-11-19): system-raised, 180-min SLA; reported for 1-5K GL only
    WHEN role='GC' AND type='notification' AND sub_type='notify_growth_consultant_gc'
         AND title = 'Low stock Alert'                                                  THEN 'Low Stock Alert'
    WHEN role='GC' AND type='seller_marketing_restart' AND sub_type='funds_issue_restart' THEN 'Low Funds (Google)'
    WHEN role='GC' AND type='seller_marketing_restart' AND sub_type='funds_diagnosis_restart'
         AND title LIKE 'Meta Restart Trigger%'                                         THEN 'Low Spend (Meta)'
    WHEN role='GC' AND type='seller_marketing_restart' AND sub_type='funds_diagnosis_restart'
         AND title LIKE 'Google Restart Trigger%'                                       THEN 'Low Spend (Google)'
    WHEN role='GC' AND type='troubleshoot_action' AND sub_type='troubleshoot_manual_action'
         AND title LIKE 'Hygiene%Fix out-of-stock SKUs%'                              THEN 'OOS'
    WHEN role='KAM' AND type='notification' AND sub_type='notify_key_account_manager_kam' THEN 'KAM Notification'
    WHEN role='KAM' AND type='seller_poc_handover'                                   THEN 'Rapport Building Call'
    WHEN role='KAM' AND type='hit_seller_shipping_issues' AND sub_type='o2s_breach_kam' THEN 'O2S Breach (KAM)'
    WHEN role='KAM' AND type='hit_seller_shipping_issues' AND sub_type='o2s_breach'  THEN 'O2S Breach'
    WHEN role='KAM' AND type='hit_seller_shipping_issues' AND sub_type='seller_first_pickup' THEN 'First Pickup'
    WHEN role='KAM' AND type='hit_seller_shipping_issues'                            THEN 'Shipping Issue (other)'
    WHEN role='KAM' AND type='callback'                                              THEN 'Callback'
    WHEN role='KAM' AND type='seller_callback_management'
         AND sub_type != 'seller_callback_overdue_sub_task'                            THEN 'Seller Callback'
    WHEN role='KAM' AND type='catalogue_website'                                     THEN 'Catalogue Request'
    WHEN role='KAM' AND type='go_live_call'                                          THEN 'Go-live Call'
    WHEN role='KAM' AND type='seller_tts_kam_churn_call'                             THEN 'Churn Call'
    WHEN role='KAM' AND type='troubleshoot_action'                                   THEN 'Troubleshoot'
    WHEN role='KAM' AND type='leadership_support_escalation'                         THEN 'Escalation'
    WHEN role='KAM' AND type='shipping_operations'                                   THEN 'Shipping Ops'
    WHEN role='KAM' AND type='finance_payments'                                      THEN 'Finance'
    WHEN role='KAM' AND type='account_dashboard'                                     THEN 'Account / Dashboard'
    WHEN role='KAM' AND type IN ('other_request','others','other')                   THEN 'Other request'
    WHEN role='KAM'                                                                  THEN 'Other'
  END AS task
  FROM base WHERE role IS NOT NULL AND nm != ''
),
-- Who called whom, for the Callback rule. Card 11230 does NOT ask whether the task was
-- closed -- it asks whether the GC actually rang the seller. It resolves the caller from
-- the call_from phone via userprofiles, and the seller four ways. Reproducing all four
-- matters: the task-linked path alone gives 69.8% where the card gives 86.5%.
-- Validated against card 11230 over its own last-30-day window: 5,072 tasks and 86.51%
-- against the card's 5,072 and 86.51%, with 81 of 84 GCs identical to two decimals. The
-- three that differ net to zero and are name-collision grouping inside the card, which
-- groups on the display name where this groups on the user id.
gcraw AS (
  SELECT ec.entity_id, ecd.call_to, ecd.created_at, up1.user_id AS caller_id
  FROM nushop.exotel_calls ec
  JOIN nushop.exotel_call_details ecd ON ec.exotel_call_sid = ecd.sid
  JOIN nushop.userprofiles up1
    ON ABS(SAFE_CAST(up1.contact_number AS FLOAT64)) = SAFE_CAST(ecd.call_from AS FLOAT64)
  WHERE ec.created_at  >= TIMESTAMP(DATE_SUB(CURRENT_DATE(), INTERVAL 92 DAY))
    AND ecd.created_at >= TIMESTAMP(DATE_SUB(CURRENT_DATE(), INTERVAL 92 DAY))
),
gccalls AS (
  SELECT caller_id, up2.user_id AS seller_id, CAST(NULL AS STRING) AS task_id, r.created_at
  FROM gcraw r JOIN nushop.userprofiles up2
    ON ABS(SAFE_CAST(up2.contact_number AS FLOAT64)) = SAFE_CAST(r.call_to AS FLOAT64)
  UNION ALL
  SELECT caller_id, r.entity_id, CAST(NULL AS STRING), r.created_at
  FROM gcraw r WHERE REGEXP_CONTAINS(r.entity_id, r'^[a-f0-9]{24}$')
  UNION ALL
  SELECT caller_id, CAST(NULL AS STRING), r.entity_id, r.created_at
  FROM gcraw r
  UNION ALL
  SELECT caller_id, cv.user_id, CAST(NULL AS STRING), r.created_at
  FROM gcraw r JOIN `seller_app_chat.conversations` cv
    ON cv.id = r.entity_id AND DATE(cv.created_at) >= DATE_SUB(CURRENT_DATE(), INTERVAL 400 DAY)
),
scored AS (
  -- One explicit due TIMESTAMP per task, so every outcome below is a plain comparison.
  --   Callback (card 11230)  -> the seller's requested time (completion_date) + 2h grace
  --   TS SOP Call            -> creation + 48h (retention team's definition)
  --   seller_callback_primary_task -> the platform's own completion_date. This task is a
  --     SCHEDULED callback: its due date is when the seller asked to be called, and it
  --     matches creation + sla_in_min for only 0.1% of rows (median gap 18.8h). Scoring
  --     it off creation measures the schedule, not the GC.
  --   everything else        -> creation + its own sla_in_min
  -- Working-hours extension (GC tasks except Callback): the platform pushes completion_date out
  -- when a task is raised on a Saturday or out of hours -- to the next working day 19:00,
  -- Sunday skipped. A pure creation + N clock counts Sunday and the night, so a TS SOP
  -- raised Sat 01:34 was booked "stuck 14.9h" at 16:31 Mon while its platform due was
  -- Mon 19:00 (task 1239435). So when completion_date sits AFTER the rule's due by at most
  -- 48h, the platform date wins. Gaps beyond 48h are reschedules (POC Handover reaches
  -- 96 days), not a working-hours shift, and are ignored so a GC cannot move their own bar.
  -- completion_date is never earlier than creation + sla_in_min (gaps there are sub-second),
  -- so this can only ever relax a bar, never tighten one.
  SELECT id, seller_id, role, task, nm, em, task_status, created_at, completed_at, assignee,
    -- Callback is keyed on the day the seller asked to be called, not the day the task was
    -- raised, again per card 11230. Every other task type stays on its creation day.
    IF(task='Callback', DATE(completion_date,'Asia/Kolkata'), cd) AS cd,
    CASE
      WHEN task = 'Callback'
        THEN TIMESTAMP_ADD(completion_date, INTERVAL 120 MINUTE)
      -- GC tasks only for now: KAM task types (First Pickup, Go-live Call, Churn Call...) carry
      -- their own completion_date semantics and were not reviewed, so the KAM tab is unchanged.
      WHEN role = 'GC' AND completion_date > rule_ts AND completion_date <= TIMESTAMP_ADD(rule_ts, INTERVAL 48 HOUR)
        THEN completion_date
      ELSE rule_ts
    END AS due_ts
  FROM (
    SELECT *, CASE
      WHEN task = 'TS SOP Call'
        THEN TIMESTAMP_ADD(created_at, INTERVAL 2880 MINUTE)
      WHEN sub_type = 'seller_callback_primary_task' AND completion_date IS NOT NULL
        THEN completion_date
      ELSE TIMESTAMP_ADD(created_at, INTERVAL sla_in_min MINUTE)
    END AS rule_ts
    FROM labelled WHERE task IS NOT NULL)
),
called AS (
  SELECT s.id, MAX(IF(c.caller_id IS NULL, 0, 1)) AS met,
         MIN(c.created_at) AS first_call
  FROM scored s
  LEFT JOIN gccalls c
    ON s.task = 'Callback'
   AND c.caller_id = s.assignee
   AND (c.seller_id = s.seller_id OR c.task_id = s.id)
   AND c.created_at >= s.created_at
   AND c.created_at <= s.due_ts
  GROUP BY 1
),
cls AS (
  -- Completion is judged on completed_at, NOT on the status label. A timestamp is a record
  -- that the work happened; the status is a label someone did or did not update, and the two
  -- disagree constantly -- ~4,400 of 6,894 breached GC tasks carried status 'closed' together
  -- with a real completed_at, and were being booked as never-finished. A task with a
  -- completed_at is therefore on_time or late; only a task with NO completed_at can be stuck.
  --
  -- Callback is scored on call evidence, so it has no 'stuck': either the GC rang inside the
  -- window or, once the window has closed, they did not. 'late' means "no call inside the
  -- window" for Callback and "finished after the deadline" everywhere else; adherence =
  -- on_time / (on_time + late + stuck) is unaffected either way.
  SELECT s.*, CASE
    WHEN s.task='Callback' AND cl.met=1                              THEN 'on_time'
    WHEN s.task='Callback' AND CURRENT_TIMESTAMP() > s.due_ts        THEN 'late'
    WHEN s.task='Callback'                                           THEN 'pending'
    WHEN s.completed_at IS NOT NULL AND s.completed_at <= s.due_ts   THEN 'on_time'
    WHEN s.completed_at IS NOT NULL                                  THEN 'late'
    WHEN CURRENT_TIMESTAMP() > s.due_ts                              THEN 'stuck'
    ELSE 'pending' END AS outcome,
    CASE
      -- "minutes over SLA" is undefined for a call-evidence rule: a missed callback is not
      -- a task still ticking, it is a window that closed. Charging it now-minus-due would
      -- book 90 days of overdue against a call that was simply never made.
      WHEN s.task='Callback' THEN 0
      WHEN s.completed_at IS NOT NULL AND s.completed_at > s.due_ts
        THEN TIMESTAMP_DIFF(s.completed_at, s.due_ts, MINUTE)
      WHEN s.completed_at IS NULL AND CURRENT_TIMESTAMP() > s.due_ts
        THEN TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), s.due_ts, MINUTE)
      ELSE 0 END AS over_min
  FROM scored s LEFT JOIN called cl ON cl.id = s.id
)
,
-- Call activity and quality per task. call_quality_score writes -1 when a call was
-- not scored, so NULLIF is essential -- averaging the sentinel drags TS SOP accuracy
-- from 66.7 down to 39.1. Roughly 30% of connected calls carry a real score.
-- Exotel is the expensive half of this query and pushed the daily refresh over the
-- BigQuery quota at 91 days. Quality needs ~28 days to be readable per GC (median 77
-- scored calls) and no more, so calls are scanned over 35 days while SLA keeps 90.
-- A window selection older than 35 days shows SLA without quality; the tab says so.
ec AS (
  SELECT entity_id, exotel_call_sid FROM nushop.exotel_calls
  WHERE entity='workboard'
    AND created_at >= TIMESTAMP(DATE_SUB(CURRENT_DATE(), INTERVAL 35 DAY))),
ed AS (
  SELECT sid, duration,
    NULLIF(SAFE_CAST(JSON_VALUE(call_quality_score,'$.accuracy_of_answers') AS FLOAT64),-1) acc,
    NULLIF(SAFE_CAST(JSON_VALUE(call_quality_score,'$.seller_satisfaction') AS FLOAT64),-1) sat,
    NULLIF(SAFE_CAST(JSON_VALUE(call_quality_score,'$.tonality_and_communication') AS FLOAT64),-1) ton,
    (NULLIF(SAFE_CAST(JSON_VALUE(call_quality_score,'$.accuracy_of_answers') AS FLOAT64),-1) IS NOT NULL
     AND NULLIF(SAFE_CAST(JSON_VALUE(call_quality_score,'$.seller_satisfaction') AS FLOAT64),-1) IS NOT NULL
     AND NULLIF(SAFE_CAST(JSON_VALUE(call_quality_score,'$.tonality_and_communication') AS FLOAT64),-1) IS NOT NULL) q_ok
  FROM nushop.exotel_call_details
  WHERE created_at >= TIMESTAMP(DATE_SUB(CURRENT_DATE(), INTERVAL 35 DAY))),
callm AS (
  -- A call counts as SCORED only when all three components are present. They are not
  -- scored together: over 30 days tonality lands on 68,626 calls but accuracy on
  -- 43,270, so counting on one and summing the others reported tonality at 111 on a
  -- 0-100 scale. One population keeps the three comparable and the composite honest.
  SELECT cls.id,
    COUNT(ec.exotel_call_sid) n_calls,
    COUNTIF(ed.duration>0) n_conn,
    COUNTIF(ed.q_ok) n_scored,
    -- seconds over connected calls only; a 0-duration ring would drag the mean down
    SUM(IF(ed.duration>0, ed.duration, NULL)) dur_sum,
    SUM(IF(ed.q_ok, ed.acc, NULL)) acc_sum,
    SUM(IF(ed.q_ok, ed.sat, NULL)) sat_sum,
    SUM(IF(ed.q_ok, ed.ton, NULL)) ton_sum
  FROM cls LEFT JOIN ec ON ec.entity_id=cls.id LEFT JOIN ed ON ed.sid=ec.exotel_call_sid
  GROUP BY 1)
SELECT cls.role, FORMAT_DATE('%Y-%m-%d', cls.cd) AS d, cls.task, cls.nm,
  ANY_VALUE(cls.em) AS em,
  ANY_VALUE(cls.assignee) AS uid,
  COUNT(*) AS created,
  COUNTIF(cls.outcome='on_time') AS on_time,
  COUNTIF(cls.outcome='late')    AS late,
  COUNTIF(cls.outcome='stuck')   AS stuck,
  COUNTIF(cls.outcome='pending') AS pending,
  CAST(ROUND(SUM(cls.over_min)) AS INT64) AS over_min_sum,
  CAST(SUM(COALESCE(callm.n_calls,0)) AS INT64)  AS calls,
  CAST(SUM(COALESCE(callm.n_conn,0)) AS INT64)   AS connected,
  CAST(SUM(COALESCE(callm.n_scored,0)) AS INT64) AS scored,
  CAST(ROUND(SUM(COALESCE(callm.acc_sum,0))) AS INT64) AS acc_sum,
  CAST(ROUND(SUM(COALESCE(callm.sat_sum,0))) AS INT64) AS sat_sum,
  CAST(ROUND(SUM(COALESCE(callm.ton_sum,0))) AS INT64) AS ton_sum,
  CAST(ROUND(SUM(COALESCE(callm.dur_sum,0))) AS INT64) AS dur_sum
FROM cls
LEFT JOIN callm ON callm.id = cls.id
GROUP BY cls.role, d, cls.task, cls.nm
ORDER BY cls.role, d, cls.task, cls.nm
"""


# ---------------------------------------------------------------------------
# GC team, GM and CL for the GC task SLA tab come from ONE place: card 12101 ("HITS Team
# Mapping Validation - Rolling - Core GC and HC"), which reads csv_upload.core_gc_mapping.
# It carries every active GC (core, 1-5K, hypercare, revival) with their GM, CL, team and
# workboard user_id. Owner's rule (2026-10-14): anyone NOT on it is 'Unmapped' -- no
# inferred GM, no sheet fallback -- so a missing row is visible rather than papered over.
MAP_CARD = 12101
MAP_TEAM = {"core_gc": "Core GC", "revival_gc": "Revival GC", "hypercare_gc": "Hypercare GC",
            "google_gc": "Google GC",
            "1-5k": "1-5K GL"}
UNMAPPED = "Unmapped"
TEAM_MAP_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "team_mapping.json")

# Owner corrections that card 12101 has not caught up with yet, keyed by normalised GM name.
# Aaruni Vaidya's team moved from CL Roopesh B to Pratyush B on 2026-10-14; the card reflects
# it from 2026-10-15, after which this entry is a no-op and can be deleted.
GM_CL_OVERRIDE = {"aaruni vaidya": "Pratyush B"}

# Owner-supplied removals (2026-09-11): not GCs carrying a real book. Dropped from
# the GC task SLA tab only -- matched on normalised name, and only for role 'GC',
# so a same-named KAM elsewhere is untouched.
EXCLUDE_GCS = {
    "vikash kumar",
    "dummy mgsv gc",
    "biplab kumar singh",
}


def _norm_name(s):
    return re.sub(r"\s+", " ", (s or "")).strip().lower()


def load_gc_map(session):
    """Card 12101 -> lookups by user_id, email and normalised name, each to (gm, cl, team).
    user_id is the workboard assignee id, so it is tried first; email and name only cover a
    row whose user_id is blank. A card failure degrades to everyone Unmapped, loudly.
    Also rewrites team_mapping.json, which every other tab reads for GC -> GM -> CL."""
    by_uid, by_em, by_nm = {}, {}, {}
    try:
        rows = list(csvmod.DictReader(io.StringIO(run_card_csv(session, MAP_CARD))))
    except Exception as e:                                       # noqa: BLE001
        print(f"  ! card {MAP_CARD} failed ({e}); every GC will read Unmapped", file=sys.stderr)
        return by_uid, by_em, by_nm
    # the CSV export uses display names ("Core Gc Email Id"); compare on a squashed key
    key = lambda k: re.sub(r"[^a-z0-9]", "", (k or "").lower())
    active = []
    for r in rows:
        r = {key(k): (v or "").strip() for k, v in r.items()}
        gm = re.sub(r"\s+", " ", r.get("gm", ""))
        cl = GM_CL_OVERRIDE.get(_norm_name(gm), r.get("cl", ""))
        v = (gm, cl, MAP_TEAM.get(r.get("teammapping", "").lower(), r.get("teammapping", "")))
        if r.get("coregc"):
            active.append({"gc": r["coregc"], "gm": gm, "cl": cl, "role": v[2], "active": True})
        if r.get("userid"):
            by_uid.setdefault(r["userid"], v)
        if r.get("coregcemailid"):
            by_em.setdefault(r["coregcemailid"].lower(), v)
        if r.get("coregc"):
            by_nm.setdefault(_norm_name(r["coregc"]), v)
    print(f"  card {MAP_CARD}: {len(rows)} GC rows, {len(by_uid)} with a user_id")
    write_team_map(apply_roster(active))
    return by_uid, by_em, by_nm


def apply_roster(active):
    """Owner's rule, 2026-12-14: the 'Team structure' sheet decides who is a current GC and which
    GM they sit under. Card 12101 is kept only for GM -> CL, which the sheet does not carry.
    A GC the card still lists but the sheet does not has left, so the row survives as
    active=False -- historical go-lives still resolve to a CL, but they are off the roster."""
    gm_cl = {}
    for x in active:
        if x.get("gm") and x.get("cl"):
            gm_cl.setdefault(_norm_name(x["gm"]), x["cl"])
    by_name = {_norm_name(x["gc"]): x for x in active}
    out, kept = [], set()
    for pr in ROSTER_GC.values():
        row = by_name.get(_norm_name(pr["name"]), {})
        kept.add(_norm_name(pr["name"]))
        cl = GM_CL_OVERRIDE.get(_norm_name(pr["gm"])) or gm_cl.get(_norm_name(pr["gm"])) or row.get("cl", "")
        out.append({"gc": pr["name"], "gm": pr["gm"], "cl": cl,
                    "role": ROSTER_ROLES[pr["role"]], "active": True})
    gone = [x for k, x in by_name.items() if k not in kept]
    for x in gone:
        out.append({**x, "active": False})
    print(f"  roster: {len(out) - len(gone)} current GCs from the Team structure sheet, "
          f"{len(gone)} card-12101 GCs marked as left")
    return out


def write_team_map(active):
    """team_mapping.json = card 12101's GCs (active) + every past GC from the previous file
    (inactive), so a historical go-live GC who has since left still resolves to a CL."""
    if not active:
        return
    try:
        with open(TEAM_MAP_FILE) as f:
            old = json.load(f)
    except (FileNotFoundError, json.JSONDecodeError):
        old = {}
    alias = old.get("aliases", {})
    seen = {alias.get(_norm_name(x["gc"]), _norm_name(x["gc"])) for x in active}
    past = []
    for x in old.get("rows", []):
        k = alias.get(_norm_name(x.get("gc")), _norm_name(x.get("gc")))
        if k and k not in seen:
            seen.add(k)
            past.append({**x, "role": (old.get("roles") or {}).get(x.get("role"), x.get("role")),
                         "cl": GM_CL_OVERRIDE.get(_norm_name(x.get("gm")), x.get("cl")), "active": False})
    # Prune aliases that now point AWAY from a real name. They came from the old mapping sheet;
    # once card 12101 spells a GC its own way ("Aanchal Agrawal", "Nikita S GC") the alias sent
    # that name to an old spelling that no longer exists, and the GC read "(no CL)" everywhere.
    active_names = {_norm_name(x["gc"]) for x in active}
    # GM lookups share this alias list ("aakash a" -> GM "aakash aakash"), so GM names count too
    all_names = (active_names | {_norm_name(x.get("gc")) for x in past}
                 | {_norm_name(x.get("gm")) for x in active + past})
    alias = {k: v for k, v in alias.items() if k not in active_names and v in all_names}
    out = {"source": f"Metabase card {MAP_CARD} (HITS Team Mapping Validation - Rolling), written by refresh.py",
           "fetched": datetime.now(timezone.utc).strftime("%Y-%m-%d"),
           "note": "active=true rows are the 'Team structure' sheet's current GCs (GC -> GM from the "
                   "sheet, GM -> CL still from card 12101); the rest are GCs who have left, carried "
                   "forward so historical go-lives still find a CL.",
           "roles": {t: t for t in MAP_TEAM.values()},
           "aliases": alias, "rows": active + past}
    with open(TEAM_MAP_FILE, "w") as f:
        json.dump(out, f, indent=1); f.write("\n")
    print(f"  team_mapping.json: {len(active)} active GCs from card {MAP_CARD}, {len(past)} past GCs kept")


# Alert tasks the owner wants reported for the 1-5K team only (2026-11-19). Other teams' GCs get
# a few of them too (Core GC ~10%), but counting those would move Core GC SLA for tasks that
# team is not measured on, so they are dropped from the GC rows and the stuck list.
ONLY_15K_TASKS = {"Low Stock Alert", "OOS", "Low Funds (Google)", "Low Spend (Meta)", "Low Spend (Google)"}
TEAM_15K = "1-5K GL"


def parse_tasksla(csv_text, gc_map=None):
    """Index days/tasks/people per role and emit compact integer rows.

    Row = [dayIdx, taskIdx, personIdx, created, on_time, late, stuck, pending,
           overMinSum, calls, connected, scored, accSum, satSum, tonSum, durSum]

    durSum is seconds over CONNECTED calls; divide by `connected`, never by `calls`.
    Quality is stored as SUMS over scored calls so any aggregation stays correct --
    averaging pre-averaged rates would weight a 1-call day like a 40-call day.
    """
    roles = {}
    days, day_ix = [], {}
    for r in csvmod.DictReader(io.StringIO(csv_text)):
        role = r["role"]
        if role == "GC" and _norm_name(r.get("nm")) in EXCLUDE_GCS:
            continue
        if role not in roles:
            roles[role] = {"tasks": [], "people": [], "_t": {}, "_p": {}, "rows": [],
                           "emails": [], "uids": [], "gms": [], "cats": [], "cls": [], "gmsrc": []}
        R = roles[role]
        d = r["d"]
        if d not in day_ix:
            day_ix[d] = len(days); days.append(d)
        t = r["task"]
        if t not in R["_t"]:
            R["_t"][t] = len(R["tasks"]); R["tasks"].append(t)
        n = r["nm"]
        if n not in R["_p"]:
            R["_p"][n] = len(R["people"]); R["people"].append(n)
            R["emails"].append((r.get("em") or "").strip().lower())
            R["uids"].append((r.get("uid") or "").strip())

        def i(k):
            try:
                return int(float(r.get(k) or 0))
            except ValueError:
                return 0
        R["rows"].append([day_ix[d], R["_t"][t], R["_p"][n],
                          i("created"), i("on_time"), i("late"), i("stuck"),
                          i("pending"), i("over_min_sum"),
                          i("calls"), i("connected"), i("scored"),
                          i("acc_sum"), i("sat_sum"), i("ton_sum"), i("dur_sum")])

    by_uid, by_em, by_nm = gc_map or ({}, {}, {})
    # one display spelling per GM, so "Vipin gautam" and "Vipin Gautam" are one row in By GM
    canon = {}
    for v in list(by_uid.values()) + list(by_em.values()) + list(by_nm.values()):
        if v[0]:
            canon.setdefault(_norm_name(v[0]), v[0])
    for role, R in roles.items():
        ems, uids = R.pop("emails", []), R.pop("uids", [])
        for i2, nm in enumerate(R["people"]):
            if role != "GC":
                R["cats"].append(""); R["gms"].append(""); R["cls"].append(""); R["gmsrc"].append("")
                continue
            m = by_uid.get(uids[i2]) or by_em.get(ems[i2]) or by_nm.get(_norm_name(nm))
            if m:
                R["gms"].append(canon.get(_norm_name(m[0]), m[0]) or UNMAPPED)
                R["cls"].append(m[1] or UNMAPPED)
                R["cats"].append(m[2] or UNMAPPED)
                R["gmsrc"].append("card")
            else:
                R["gms"].append(UNMAPPED); R["cls"].append(UNMAPPED)
                R["cats"].append(UNMAPPED); R["gmsrc"].append("none")
        R.pop("_t"); R.pop("_p")
    if "GC" in roles:
        G = roles["GC"]
        G["rows"] = [x for x in G["rows"]
                     if not (G["tasks"][x[1]] in ONLY_15K_TASKS and G["cats"][x[2]] != TEAM_15K)]
        src = roles["GC"]["gmsrc"]
        print(f"  card {MAP_CARD} maps {src.count('card')} of {len(src)} GCs carrying tasks; "
              f"{src.count('none')} Unmapped")

    order = sorted(range(len(days)), key=lambda k: days[k])
    remap = {old: new for new, old in enumerate(order)}
    for R in roles.values():
        for row in R["rows"]:
            row[0] = remap[row[0]]
        R["rows"].sort()
    return {"days": [days[k] for k in order], "roles": roles}


# ---------------------------------------------------------------------------
# The stuck AND late-completed tasks themselves, so the GC/GM report can list them
# rather than just count them. Deliberately a separate query: it needs no call evidence and no
# quality JSON, which is the expensive half of TASKSLA_SQL.
#
# The scoring must reproduce TASKSLA_SQL's 'stuck' bucket exactly or the list
# will not tie out to the KPI above it: stuck = NO completed_at AND past its due
# timestamp, with TS SOP Call at a fixed 48h and seller_callback_primary_task
# on the seller's booked completion_date, then the same working-hours extension
# (platform completion_date when it is 0-48h later). Callback is excluded outright -- it is
# scored on call evidence, so it has no 'stuck' state at all -- and so is
# seller_callback_overdue_sub_task, a rolling 4h escalation alarm bolted onto a
# primary callback rather than a unit of work (one stalled callback spawned a
# chain of them across three different people).
STUCK_SQL = r"""
WITH base AS (
  SELECT t.id, t.seller_id, t.type, t.sub_type, t.title, t.status AS task_status,
    t.created_at, t.completed_at, t.sla_in_min, t.completion_date,
    DATE(t.created_at,'Asia/Kolkata') AS cd,
    COALESCE(NULLIF(TRIM(s.display_name),''),
             REGEXP_REPLACE(TRIM(CONCAT(COALESCE(s.first_name,''),' ',COALESCE(s.last_name,''))),r'\s+',' ')) AS sname,
    REGEXP_REPLACE(TRIM(CONCAT(COALESCE(u.first_name,''),' ',COALESCE(u.last_name,''))),r'\s+',' ') AS nm,
    CASE WHEN u._id IN __GC_IDS__ THEN 'GC' END AS role
  FROM nushop.workboard_tasks t
  JOIN nushop.sellers s ON t.seller_id = s._id AND s.seller_account_status='hit' AND s.user_type='seller'
  LEFT JOIN nushop.users u ON t.assignee = u._id
  WHERE DATE(t.created_at) >= DATE_SUB(CURRENT_DATE(), INTERVAL 91 DAY)
    AND DATE(t.created_at) <= DATE_ADD(CURRENT_DATE(), INTERVAL 1 DAY)
    AND DATE(t.created_at,'Asia/Kolkata') >= DATE_SUB(CURRENT_DATE('Asia/Kolkata'), INTERVAL 90 DAY)
    AND DATE(t.created_at,'Asia/Kolkata') <= CURRENT_DATE('Asia/Kolkata')
),
lab AS (
  SELECT *, CASE
    WHEN type='callback' AND sub_type='early_retention_call'        THEN 'Retention Call'
    WHEN type='seller_callback_management'
         AND sub_type != 'seller_callback_overdue_sub_task'         THEN 'Seller Callback'
    WHEN type='troubleshoot_action' AND sub_type='troubleshoot_sop' THEN 'TS SOP Call'
    WHEN type='seller_poc_handover'                                 THEN 'POC Handover'
    WHEN type='other_request' AND title LIKE '[Post-call]%'         THEN 'Commitment Task'
    WHEN type='notification' AND sub_type='notify_growth_consultant_gc' AND title = 'Low stock Alert' THEN 'Low Stock Alert'
    WHEN type='seller_marketing_restart' AND sub_type='funds_issue_restart' THEN 'Low Funds (Google)'
    WHEN type='seller_marketing_restart' AND sub_type='funds_diagnosis_restart'
         AND title LIKE 'Meta Restart Trigger%'                     THEN 'Low Spend (Meta)'
    WHEN type='seller_marketing_restart' AND sub_type='funds_diagnosis_restart'
         AND title LIKE 'Google Restart Trigger%'                   THEN 'Low Spend (Google)'
    WHEN type='troubleshoot_action' AND sub_type='troubleshoot_manual_action'
         AND title LIKE 'Hygiene%Fix out-of-stock SKUs%'          THEN 'OOS'
  END AS task FROM base WHERE role='GC' AND nm != ''
),
sc0 AS (
  SELECT *, CASE
    WHEN task='TS SOP Call' THEN TIMESTAMP_ADD(created_at, INTERVAL 2880 MINUTE)
    WHEN sub_type='seller_callback_primary_task' AND completion_date IS NOT NULL THEN completion_date
    ELSE TIMESTAMP_ADD(created_at, INTERVAL sla_in_min MINUTE) END AS rule_ts
  FROM lab WHERE task IS NOT NULL
),
sc AS (
  -- working-hours extension, identical to TASKSLA_SQL's scored CTE
  SELECT *, IF(completion_date > rule_ts AND completion_date <= TIMESTAMP_ADD(rule_ts, INTERVAL 48 HOUR),
               completion_date, rule_ts) AS due_ts
  FROM sc0
)
-- kind 0 = stuck: NO completed_at and past due (matches TASKSLA_SQL's cls -- a task carrying a
--          finish timestamp is on_time or late, never stuck, whatever its status label says)
-- kind 1 = completed beyond SLA: completed_at after due; over_min is how late it finished
SELECT id AS task_id, FORMAT_DATE('%Y-%m-%d', cd) AS d, task, nm, seller_id,
  COALESCE(sname,'') AS sname, sub_type, task_status,
  FORMAT_TIMESTAMP('%Y-%m-%d', due_ts, 'Asia/Kolkata') AS due_d,
  FORMAT_TIMESTAMP('%H:%M', due_ts, 'Asia/Kolkata') AS due_hm,
  FORMAT_TIMESTAMP('%Y-%m-%d', completed_at, 'Asia/Kolkata') AS done_d,
  FORMAT_TIMESTAMP('%H:%M', completed_at, 'Asia/Kolkata') AS done_hm,
  IF(completed_at IS NULL, 0, 1) AS kind,
  CAST(ROUND(TIMESTAMP_DIFF(COALESCE(completed_at, CURRENT_TIMESTAMP()), due_ts, MINUTE)) AS INT64) AS over_min
FROM sc
WHERE (completed_at IS NULL AND CURRENT_TIMESTAMP() > due_ts) OR completed_at > due_ts
ORDER BY over_min DESC
"""

STUCK_STATUS = ["pending", "closed", "no status", "completed"]


def parse_stuck(csv_text):
    """Task-level stuck rows with their OWN index arrays.

    Deliberately not keyed into taskSla's arrays: doing that meant appending any
    unseen name to taskSla.roles.GC.people, which would have quietly put the three
    EXCLUDE_GCS names back into the roster with a row of zeroes. The UI joins these
    to the aggregate by name and date string instead, and EXCLUDE_GCS is applied
    here too so the two views agree on who exists.

    Row = [dayIdx, taskIdx, personIdx, sellerIdx, subIdx, statusIdx, overMin, dueDayIdx, taskId,
           kind, doneDayIdx, dueHM, doneHM]
    kind 0 = stuck (still open past SLA), 1 = completed beyond SLA; doneDayIdx is -1 when open.
    dueHM / doneHM are 'HH:MM' IST ('' when unknown) so the table can show the clock time --
    a date-only Due hid that a TS SOP raised 01:34 was due 01:34, not end of day.

    taskId is the raw workboard_tasks.id, carried inline rather than indexed: it is
    unique per row, so an index table would be the same bytes plus a lookup.
    """
    days, people, tasks, sellers, snames, subs = [], [], [], [], [], []
    di, pi, ti, si, bi = {}, {}, {}, {}, {}

    def idx(v, arr, m):
        if v not in m:
            m[v] = len(arr); arr.append(v)
        return m[v]

    out = []
    for r in csvmod.DictReader(io.StringIO(csv_text)):
        nm = (r.get("nm") or "").strip()
        if _norm_name(nm) in EXCLUDE_GCS:
            continue
        sid = r["seller_id"]
        if sid not in si:
            si[sid] = len(sellers); sellers.append(sid); snames.append(r.get("sname") or "")
        try:
            om = int(round(float(r.get("over_min") or 0)))
        except ValueError:
            om = 0
        st = (r.get("task_status") or "").strip() or "no status"
        if st not in STUCK_STATUS:
            STUCK_STATUS.append(st)
        kind = 1 if (r.get("kind") or "0").strip() == "1" else 0
        out.append([idx(r["d"], days, di), idx(r["task"], tasks, ti), idx(nm, people, pi),
                    si[sid], idx((r.get("sub_type") or "").strip(), subs, bi),
                    STUCK_STATUS.index(st), om,
                    idx(r.get("due_d") or r["d"], days, di), r.get("task_id") or "",
                    kind, idx(r["done_d"], days, di) if kind and r.get("done_d") else -1,
                    (r.get("due_hm") or "").strip(),
                    (r.get("done_hm") or "").strip() if kind else ""])
    out.sort(key=lambda x: (x[9], -x[6]))
    return {"days": days, "people": people, "tasks": tasks, "sellers": sellers,
            "names": snames, "subs": subs, "status": STUCK_STATUS, "rows": out}


# ---------------------------------------------------------------------------
# Pre-live video-call adoption. Denominator = go-lives on the day; numerator =
# sellers who had at least one pre_live_call session they actually joined
# (seller_joined). Card 14642 is the reference for how a session is read.
#
# Go-live DAY is anchored on the canonical go-live WEEK (first ISO week over
# 1000 on the HIT team) and then the first spending day inside it. Taking
# MIN(spend day) straight off a short window would relabel an old seller as a
# new go-live the moment the window cut off their real first day.
#
# Consequence worth knowing: the week has to clear 1000 before a seller counts,
# so the newest day or two is always provisional and reads low.
#
# GC/GM are the seller's CURRENT mapping, per the owner -- not the POC who
# actually ran the call.
PRELIVE_SQL = r"""
WITH
-- Late ramp. A seller already spending on HIT long before their first >Rs1000 week never
-- "went live" that week; they just crossed a line. Measured 2026-W36..W49: 3,328 of 3,349
-- go-lives cleared Rs1000 within one ISO week of their first Rs100 week, 21 took two to four,
-- and 8 took longer. Those 8 land in a cohort months after they started, and -- because the
-- GC/GM cutoff below is the first Rs100 DAY, not the Rs1000 week -- they are credited to
-- whoever held them back then. Example: ZUNASIKA (699c16f724d180a241b2e5a3), a seller since
-- Feb 2026 spending Rs50-850 a week from June, first Rs1000 week 2026-W45, GM attributed to
-- the Mar-2026 holder though the account moved on in Sep. Four ISO weeks is the cut: it keeps
-- every plausible slow first month and drops only the 8.
late_ramp AS (
  SELECT seller_id FROM nushop.gc_view_3 WHERE team_mapping='HIT' GROUP BY 1
  HAVING DATE_DIFF(MIN(IF(marketing_spend>1000,start_date,NULL)),
                   MIN(IF(marketing_spend>=100,start_date,NULL)), ISOWEEK) > 4
),
glw AS (
  SELECT seller_id, MIN(start_date) gwk
  FROM nushop.gc_view_3 WHERE marketing_spend > 1000 AND team_mapping='HIT'
    AND seller_id NOT IN (SELECT seller_id FROM late_ramp)
  GROUP BY 1 HAVING MIN(start_date) >= DATE_SUB(CURRENT_DATE('Asia/Kolkata'), INTERVAL 62 DAY)
),
ds AS (
  SELECT g.seller_id, DATE(m.date) d, m.spend/1.18 sp
  FROM glw g JOIN nushop.marketing_spends m ON m.seller_id=g.seller_id
  WHERE DATE(m.date) >= DATE_SUB(CURRENT_DATE(), INTERVAL 70 DAY) AND m.marketing_channel!='whatsapp'
  UNION ALL
  SELECT g.seller_id, f.spend_date, f.spend FROM glw g
  JOIN nushop.google_marketing_insights_master f ON f.seller_id=g.seller_id
  WHERE f.breakdown_key IS NULL AND f.spend_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 70 DAY)
  UNION ALL
  SELECT g.seller_id, DATE(f.spend_date,'Asia/Kolkata'), f.spend FROM glw g
  JOIN fb_marketings.fb_marketing_insights f ON f.seller_id=g.seller_id
  WHERE f.breakdown_key IS NULL AND DATE(f.spend_date) >= DATE_SUB(CURRENT_DATE(), INTERVAL 71 DAY)
    AND DATE(f.spend_date,'Asia/Kolkata') >= DATE_SUB(CURRENT_DATE(), INTERVAL 70 DAY)
),
gld AS (
  SELECT s.seller_id, MIN(s.d) gd
  FROM (SELECT seller_id, d, SUM(sp) sp FROM ds GROUP BY 1,2) s
  JOIN glw g USING(seller_id)
  WHERE s.sp >= 100 AND s.d >= g.gwk GROUP BY 1
),
ev AS (
  SELECT se.session_id, se.event, se.created_at ts, se.actor,
    COALESCE(REGEXP_EXTRACT(se.actor,r'^guest-([0-9a-f]{24})-'),
             REGEXP_EXTRACT(se.actor,r'^([0-9a-f]{24})$')) eid,
    CASE WHEN REGEXP_CONTAINS(se.actor,r'^EG_') OR se.actor='livekit' THEN 'bot'
         WHEN u._id IS NULL THEN 'unknown'
         WHEN REGEXP_CONTAINS(u.role,r'(^|,)\s*seller\s*(,|$)') THEN 'seller'
         ELSE 'poc' END party
  FROM meet_service.session_events se
  LEFT JOIN nushop.users u ON u._id=COALESCE(
    REGEXP_EXTRACT(se.actor,r'^guest-([0-9a-f]{24})-'),
    REGEXP_EXTRACT(se.actor,r'^([0-9a-f]{24})$'))
  WHERE se.use_case_key='pre_live_call' AND DATE(se.created_at) >= '2026-08-20'
),
-- Call length = time the seller and a POC were on together, exactly as card 15609 computes it:
-- each party's join/leave intervals are merged into islands first, so two POCs present at once
-- do not double the time; a missing participant_left falls back to the session end.
sess_end AS (SELECT session_id, MAX(ts) ended_at FROM ev WHERE event IN ('session_ended','call_ended') GROUP BY 1),
pres AS (
  SELECT session_id, actor, party, event, ts joined_at,
    LEAD(ts) OVER (PARTITION BY session_id, actor ORDER BY ts) left_at
  FROM ev WHERE event IN ('participant_joined','participant_left') AND party IN ('seller','poc')
),
iv AS (
  SELECT p.session_id, p.party, p.joined_at, COALESCE(p.left_at, e.ended_at, p.joined_at) left_at
  FROM pres p LEFT JOIN sess_end e USING(session_id) WHERE p.event='participant_joined'
),
ivf AS (SELECT *, MAX(left_at) OVER (PARTITION BY session_id, party ORDER BY joined_at
          ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) pml FROM iv),
ivi AS (SELECT *, COUNTIF(pml IS NULL OR joined_at>pml) OVER (PARTITION BY session_id, party ORDER BY joined_at
          ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) isl FROM ivf),
mg AS (SELECT session_id, party, isl, MIN(joined_at) j, MAX(left_at) l FROM ivi GROUP BY 1,2,3),
ovl AS (
  SELECT s.session_id, SUM(TIMESTAMP_DIFF(LEAST(s.l,p.l), GREATEST(s.j,p.j), SECOND)) dur
  FROM mg s JOIN mg p ON p.session_id=s.session_id AND s.party='seller' AND p.party='poc'
  WHERE LEAST(s.l,p.l) > GREATEST(s.j,p.j) GROUP BY 1
),
-- Call quality = final_score from meet_service.recordings.call_scoring (card 15559). It is a
-- Python-repr string; only the numeric final_score is needed, so a regex replaces the card's JS
-- parser. Calls the scorer marks invalid carry final_score None and are left out, not read as 0.
qs AS (
  SELECT session_id,
    AVG(SAFE_CAST(REGEXP_EXTRACT(CAST(call_scoring AS STRING), r"['\"]final_score['\"]:\s*(-?[0-9.]+)") AS FLOAT64)) q
  FROM meet_service.recordings WHERE created_at >= TIMESTAMP('2026-08-20') GROUP BY 1
),
sess AS (
  SELECT session_id, MAX(IF(party='seller', eid, NULL)) seller_id,
    COUNTIF(event='participant_joined' AND party='seller')>0 seller_joined,
    COUNTIF(event='participant_joined' AND party='poc')>0    poc_joined,
    MIN(ts) t0, MIN(IF(event='participant_joined' AND party='seller', ts, NULL)) sj_ts
  FROM ev GROUP BY 1
),
per AS (
  SELECT s.seller_id, MAX(IF(s.seller_joined,1,0)) sj, MAX(IF(s.poc_joined,1,0)) pj,
         COUNT(*) n_sessions, MIN(s.t0) first_sess, MIN(s.sj_ts) first_join,
         COUNTIF(o.dur > 0) n_calls, SUM(IFNULL(o.dur,0)) dur_sec,
         COUNTIF(q.q IS NOT NULL) n_q, SUM(IFNULL(q.q,0)) q_sum
  FROM sess s LEFT JOIN ovl o USING(session_id) LEFT JOIN qs q USING(session_id)
  WHERE s.seller_id IS NOT NULL GROUP BY 1
),
mgr AS (
  SELECT seller_id,
    MAX(IF(manager_type='growth_consultant',
      REGEXP_REPLACE(TRIM(CONCAT(COALESCE(u.first_name,''),' ',COALESCE(u.last_name,''))),r'\s+',' '),NULL)) gc,
    MAX(IF(manager_type='growth_manager',
      REGEXP_REPLACE(TRIM(CONCAT(COALESCE(u.first_name,''),' ',COALESCE(u.last_name,''))),r'\s+',' '),NULL)) gm
  FROM nushop.seller_managers sm LEFT JOIN nushop.users u ON sm.manager_id=u._id GROUP BY 1
)
-- One row per go-live seller; parse_prelive rolls these up into the day/GC/GM rows and keeps the
-- seller list for the drilldown. A seller counts on their GO-LIVE day, whenever the call happened.
SELECT d.seller_id,
  COALESCE(NULLIF(TRIM(s.display_name),''),'') AS name,
  FORMAT_DATE('%Y-%m-%d', d.gd) AS d,
  COALESCE(NULLIF(TRIM(m.gc),''),'Self serve') AS gc,
  COALESCE(NULLIF(TRIM(m.gm),''),'(no GM)')    AS gm,
  COALESCE(p.n_sessions,0) AS sessions,
  COALESCE(p.sj,0)         AS seller_joined,
  COALESCE(p.pj,0)         AS poc_joined,
  FORMAT_DATE('%Y-%m-%d', DATE(p.first_sess,'Asia/Kolkata')) AS link_d,
  FORMAT_DATE('%Y-%m-%d', DATE(p.first_join,'Asia/Kolkata')) AS call_d,
  COALESCE(p.n_calls,0) AS calls, COALESCE(p.dur_sec,0) AS dur_sec,
  COALESCE(p.n_q,0) AS q_n, ROUND(COALESCE(p.q_sum,0),1) AS q_sum
FROM gld d
LEFT JOIN per p USING(seller_id)
LEFT JOIN mgr m USING(seller_id)
LEFT JOIN nushop.sellers s ON s._id=d.seller_id
-- pre_live_call events only exist from 2026-08-20; earlier go-lives would read as 0%
-- adoption when the truth is that there is no session data for them at all
WHERE d.gd >= DATE '2026-08-20'
ORDER BY 3,4,1
"""


def parse_prelive(csv_text):
    """Per-seller CSV -> days[]/gcs[]/gms[] +
    rows    [dayIdx, gcIdx, gmIdx, golives, sessions, sellerJoined, pocJoined]  (day x GC x GM rollup)
    sellers [sellerId, name, dayIdx, gcIdx, gmIdx, sessions, sellerJoined, pocJoined, linkDate, callDate,
             calls, durSec, qN, qSum]
    calls = sessions where seller and POC overlapped; durSec sums that overlap; qN/qSum are the
    scored calls and their final_score total. Averages are sum/count at any roll-up."""
    days, gcs, gms = [], [], []
    di, ci, mi = {}, {}, {}

    def idx(v, arr, m):
        if v not in m:
            m[v] = len(arr); arr.append(v)
        return m[v]

    sellers = []
    for r in csvmod.DictReader(io.StringIO(csv_text)):
        def gi(k):
            try:
                return int(round(float(r.get(k) or 0)))
            except ValueError:
                return 0
        sellers.append([r["seller_id"], r.get("name") or "", idx(r["d"], days, di),
                        idx(r["gc"], gcs, ci), idx(r["gm"], gms, mi),
                        gi("sessions"), gi("seller_joined"), gi("poc_joined"),
                        r.get("link_d") or "", r.get("call_d") or "",
                        gi("calls"), gi("dur_sec"), gi("q_n"), round(float(r.get("q_sum") or 0), 1)])
    order = sorted(range(len(days)), key=lambda k: days[k])
    remap = {o: n for n, o in enumerate(order)}
    for s in sellers:
        s[2] = remap[s[2]]
    sellers.sort(key=lambda s: (s[2], s[0]))
    return {"days": [days[k] for k in order], "gcs": gcs, "gms": gms,
            "rows": _prelive_rows(sellers), "sellers": sellers}


def _prelive_rows(sellers):
    """day x GC x GM rollup of the per-seller pre-live list."""
    agg = {}
    for s in sellers:
        a = agg.setdefault((s[2], s[3], s[4]), [0, 0, 0, 0, 0, 0, 0, 0])
        a[0] += 1; a[1] += s[5]; a[2] += s[6]; a[3] += s[7]
        a[4] += s[10]; a[5] += s[11]; a[6] += s[12]; a[7] = round(a[7] + s[13], 1)
    return sorted([list(k) + v for k, v in agg.items()])


# Sellers moved out of the core book, by day (owner, 2026-10-27). nushop.changeslogs logs each move
# with the DESTINATION as the subcategory (verified 2026-10-27): 'revival' kickstarter->revival,
# 'self-serve' hit->self-serve, 'hypercare' revival->hypercare, 'revival_churn' / 'tts_churn' /
# 'prelive_churn', and seller_account_status ->self-serve / ->deactivated. A row whose initial and
# final value match is a re-save, not a move. HIT go-live sellers only (any go-live date); one row
# per seller, move and day.
MOVES_FROM = "2025-12-01"
MOVES = ["Self serve", "Revival", "Hypercare", "Churn", "Deactivated"]
MOVES_SQL = r"""
WITH hit AS (SELECT DISTINCT seller_id FROM nushop.gc_view_3 WHERE marketing_spend > 1000 AND team_mapping='HIT'),
ev AS (
  SELECT c.seller_id, DATE(c.createdat,'Asia/Kolkata') d,
    CASE
      WHEN c.subcategory IN ('self-serve','seller_account_status') AND c.final_value='self-serve' THEN 'Self serve'
      WHEN c.subcategory='revival' AND c.final_value='revival' THEN 'Revival'
      WHEN c.subcategory='hypercare' AND c.final_value='hypercare' THEN 'Hypercare'
      WHEN c.subcategory IN ('revival_churn','tts_churn','prelive_churn') AND c.final_value=c.subcategory THEN 'Churn'
      WHEN c.subcategory='seller_account_status' AND c.final_value='deactivated' THEN 'Deactivated'
    END mv
  FROM nushop.changeslogs c
  WHERE DATE(c.createdat) >= DATE '%(from)s' AND c.createdat >= TIMESTAMP('%(from)s')
    AND c.subcategory IN ('self-serve','seller_account_status','revival','hypercare','revival_churn','tts_churn','prelive_churn')
    AND IFNULL(c.initial_value,'') != IFNULL(c.final_value,'')
)
SELECT DISTINCT e.seller_id, e.mv, FORMAT_DATE('%%Y-%%m-%%d', e.d) d
FROM ev e JOIN hit h USING(seller_id)
WHERE e.mv IS NOT NULL
ORDER BY d, e.mv, e.seller_id
""" % {"from": MOVES_FROM}


def parse_moves(csv_text):
    """days[] + sellers[] + rows [dayIdx, moveIdx, sellerIdx]; moves are the MOVES labels."""
    days, sellers, di, si, out = [], [], {}, {}, []
    for r in csvmod.DictReader(io.StringIO(csv_text)):
        mv = (r.get("mv") or "").strip()
        if mv not in MOVES:
            continue
        d, sid = r["d"], r["seller_id"]
        if d not in di:
            di[d] = len(days); days.append(d)
        if sid not in si:
            si[sid] = len(sellers); sellers.append(sid)
        out.append([di[d], MOVES.index(mv), si[sid]])
    return {"moves": MOVES, "from": MOVES_FROM, "days": days, "sellers": sellers, "rows": out}


# Day-by-day W3 spend for recent go-live cohorts, for the projected-W3 point on the Offers tab
# (owner, 2026-10-30): a seller part-way through W3 is projected from how sellers in the same spot
# (W2 outcome, spend so far by the same day) finished in past cohorts. Cohorts use DIAG_SQL's go-live
# (first ISO week over Rs 1,000 in gc_view_3, HIT), but gc_view_3 is one row per seller per WEEK, so the
# days come from the same daily source the GC & GM queries use: marketing_spends (net of GST) through
# D-2, live Google / Meta insights for D-1. Today's partial day is left out. dd = day of W3, 0 = Monday.
W3DAILY_SQL = r"""
WITH
-- Late ramp. A seller already spending on HIT long before their first >Rs1000 week never
-- "went live" that week; they just crossed a line. Measured 2026-W36..W49: 3,328 of 3,349
-- go-lives cleared Rs1000 within one ISO week of their first Rs100 week, 21 took two to four,
-- and 8 took longer. Those 8 land in a cohort months after they started, and -- because the
-- GC/GM cutoff below is the first Rs100 DAY, not the Rs1000 week -- they are credited to
-- whoever held them back then. Example: ZUNASIKA (699c16f724d180a241b2e5a3), a seller since
-- Feb 2026 spending Rs50-850 a week from June, first Rs1000 week 2026-W45, GM attributed to
-- the Mar-2026 holder though the account moved on in Sep. Four ISO weeks is the cut: it keeps
-- every plausible slow first month and drops only the 8.
late_ramp AS (
  SELECT seller_id FROM nushop.gc_view_3 WHERE team_mapping='HIT' GROUP BY 1
  HAVING DATE_DIFF(MIN(IF(marketing_spend>1000,start_date,NULL)),
                   MIN(IF(marketing_spend>=100,start_date,NULL)), ISOWEEK) > 4
),
golive AS (
  SELECT seller_id, MIN(start_date) golive_date, FORMAT_DATE('%G-W%V', MIN(start_date)) gw
  FROM nushop.gc_view_3 WHERE marketing_spend > 1000 AND team_mapping='HIT'
    AND seller_id NOT IN (SELECT seller_id FROM late_ramp)
  GROUP BY seller_id
  HAVING MIN(start_date) >= DATE_SUB(CURRENT_DATE(), INTERVAL 150 DAY)
     AND DATE_TRUNC(MIN(start_date),ISOWEEK) < DATE_TRUNC(CURRENT_DATE(),ISOWEEK)
),
c AS (SELECT seller_id, gw, DATE_ADD(DATE_TRUNC(golive_date, ISOWEEK), INTERVAL 21 DAY) w3mon FROM golive),
ts AS (
  SELECT seller_id, DATE(date) d, spend/1.18 sp FROM `nushop.marketing_spends`
    WHERE DATE(date) >= DATE_SUB(CURRENT_DATE(), INTERVAL 140 DAY) AND DATE(date) <= DATE_SUB(CURRENT_DATE(), INTERVAL 2 DAY)
      AND marketing_channel != 'whatsapp'
  UNION ALL SELECT seller_id, spend_date, spend FROM `nushop.google_marketing_insights_master`
    WHERE breakdown_key IS NULL AND spend_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
  UNION ALL SELECT seller_id, DATE(spend_date, "Asia/Kolkata"), spend FROM `fb_marketings.fb_marketing_insights`
    WHERE breakdown_key IS NULL AND DATE(spend_date) >= DATE_SUB(CURRENT_DATE(), INTERVAL 2 DAY)
      AND DATE(spend_date, "Asia/Kolkata") >= DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
)
SELECT c.seller_id, c.gw, DATE_DIFF(t.d, c.w3mon, DAY) dd, ROUND(SUM(t.sp)) sp
FROM c JOIN ts t ON t.seller_id = c.seller_id
WHERE t.d BETWEEN c.w3mon AND LEAST(DATE_ADD(c.w3mon, INTERVAL 6 DAY), DATE_SUB(CURRENT_DATE('Asia/Kolkata'), INTERVAL 1 DAY))
GROUP BY 1,2,3 HAVING sp > 0
ORDER BY 2,1,3
"""


def parse_w3daily(csv_text):
    """{asof, sellers{seller_id: [gw, [d0..d6]]}} -- day-by-day W3 spend, Rs, Monday first.
    asof = the last full day the daily source covers: yesterday in IST."""
    asof = (datetime.now(timezone.utc) + timedelta(hours=5, minutes=30) - timedelta(days=1)).strftime("%Y-%m-%d")
    sellers = {}
    for r in csvmod.DictReader(io.StringIO(csv_text)):
        try:
            dd, sp = int(r["dd"]), int(round(float(r.get("sp") or 0)))
        except (TypeError, ValueError):
            continue
        if 0 <= dd <= 6:
            sellers.setdefault(r["seller_id"], [r["gw"], [0] * 7])[1][dd] += sp
    return {"asof": asof, "sellers": sellers}


NO_GOLIVE_GC = "No go-live GC"


def prelive_by_golive(pl, gcgms):
    """Re-attribute pre-live sellers to the GC/GM they had AT GO-LIVE (owner, 2026-10-26), taken from
    the GC & GM payload's changelog reconstruction, instead of seller_managers' current assignment:
    sellers handed on after go-live (e.g. to Aaruni Vaidya's team or Self serve) belong to the GC who
    took them live. A seller with no go-live GC on record goes under NO_GOLIVE_GC."""
    nm = gcgms["names"]
    # r[20]/r[22] are the GO-LIVE pair. r[1]/r[2] are the W3 owner, which is not what a
    # pre-live call belongs to: only the go-live GC can have made it.
    gl = {r[0]: (nm[r[20]] if len(r) > 20 and r[20] >= 0 else None,
                 nm[r[22]] if len(r) > 22 and r[22] >= 0 else None) for r in gcgms["rows"]
          if r[1] >= 0 or r[2] >= 0}       # unowned go-lives were never in this map; keep pre-live as it was
    gcs, gms, ci, mi = [], [], {}, {}

    def idx(v, arr, m):
        if v not in m:
            m[v] = len(arr); arr.append(v)
        return m[v]

    for s in pl["sellers"]:
        gc, gm = gl.get(s[0], (None, None))
        s[3] = idx(gc or NO_GOLIVE_GC, gcs, ci)
        s[4] = idx(gm or "(no GM)", gms, mi)
    return {**pl, "gcs": gcs, "gms": gms, "rows": _prelive_rows(pl["sellers"])}


# ---------------------------------------------------------------------------
# SUMMARY tab (owner, 2026-11-07): every L2 of the "W3 Retention PFS - Program Plan" sheet as a metric
# row, by go-live ISO week, for CORE GC go-lives only. Core GC = the seller's GC on the go-live date
# (analytics.seller_poc_timeline) is a core_gc row of csv_upload.core_gc_mapping, which is what card
# 12101 reads. Inputs are measured inside the seller's first weeks (W0-W2 = days 0-20 from the go-live
# week's Monday, W0-W3 = days 0-27) so they come before the W3 outcome.
# Each query returns long rows: gw, m (metric id), we (weeks elapsed), num, den -> the week's value, and
# nw/rw, nwo/rwo -> W3-mature sellers in the metric's good / bad state and how many retained at W3.
# The UI (index.html, SUM_M / SUM_LEVERS) holds labels, direction and the PFS mapping.
# Split three ways so no single job runs long; each one ran in well under three minutes on 2026-11-07.
# Rolling window: go-live weeks from 18 ISO weeks back. Scans are bounded to match (tasks 150 days,
# calls / orders / Meta spend 140 days).
SUMMARY_WEEKS = 18
SUMMARY_TASKS_SQL = r"""
WITH
-- Late ramp. A seller already spending on HIT long before their first >Rs1000 week never
-- "went live" that week; they just crossed a line. Measured 2026-W36..W49: 3,328 of 3,349
-- go-lives cleared Rs1000 within one ISO week of their first Rs100 week, 21 took two to four,
-- and 8 took longer. Those 8 land in a cohort months after they started, and -- because the
-- GC/GM cutoff below is the first Rs100 DAY, not the Rs1000 week -- they are credited to
-- whoever held them back then. Example: ZUNASIKA (699c16f724d180a241b2e5a3), a seller since
-- Feb 2026 spending Rs50-850 a week from June, first Rs1000 week 2026-W45, GM attributed to
-- the Mar-2026 holder though the account moved on in Sep. Four ISO weeks is the cut: it keeps
-- every plausible slow first month and drops only the 8.
late_ramp AS (
  SELECT seller_id FROM nushop.gc_view_3 WHERE team_mapping='HIT' GROUP BY 1
  HAVING DATE_DIFF(MIN(IF(marketing_spend>1000,start_date,NULL)),
                   MIN(IF(marketing_spend>=100,start_date,NULL)), ISOWEEK) > 4
),
core AS (
  -- card 12101 reads csv_upload.core_gc_mapping; core GCs only (team_mapping = core_gc)
  SELECT DISTINCT COALESCE(NULLIF(TRIM(m.user_id),''), u._id) uid
  FROM csv_upload.core_gc_mapping m LEFT JOIN nushop.users u ON LOWER(TRIM(u.email))=LOWER(TRIM(m.core_gc_email_id))
  WHERE LOWER(m.team_mapping)='core_gc'),
gl0 AS (
  SELECT seller_id, MIN(start_date) gl, DATE_TRUNC(MIN(start_date),ISOWEEK) gd, FORMAT_DATE('%G-W%V', MIN(start_date)) gw
  FROM nushop.gc_view_3 WHERE marketing_spend>1000 AND team_mapping='HIT' AND seller_id NOT IN (SELECT seller_id FROM late_ramp) GROUP BY 1
  HAVING MIN(start_date) >= DATE_TRUNC(DATE_SUB(CURRENT_DATE(), INTERVAL 18 WEEK), ISOWEEK) AND DATE_TRUNC(MIN(start_date),ISOWEEK) < DATE_TRUNC(CURRENT_DATE(),ISOWEEK)),
-- GC on the go-live date from analytics.seller_poc_timeline
gcat AS (
  SELECT g.seller_id, ARRAY_AGG(t.poc_id ORDER BY t.start_date DESC LIMIT 1)[OFFSET(0)] gc_id
  FROM gl0 g JOIN analytics.seller_poc_timeline t ON t.seller_id=g.seller_id AND t.poc_type='Growth Consultant'
   AND DATE(t.start_date) <= DATE_ADD(g.gl, INTERVAL 6 DAY) AND (t.end_date IS NULL OR DATE(t.end_date) >= g.gl)
  GROUP BY 1),
spw AS (
  SELECT g.seller_id,
    SUM(IF(DATE_DIFF(v.start_date,g.gl,ISOWEEK)=1, v.marketing_spend,0)) s1,
    SUM(IF(DATE_DIFF(v.start_date,g.gl,ISOWEEK)=2, v.marketing_spend,0)) s2,
    SUM(IF(DATE_DIFF(v.start_date,g.gl,ISOWEEK)=3, v.marketing_spend,0)) s3,
    SUM(IF(DATE_DIFF(v.start_date,g.gl,ISOWEEK) BETWEEN 0 AND 3, v.rtos,0)) rto03,
    SUM(IF(DATE_DIFF(v.start_date,g.gl,ISOWEEK) BETWEEN 0 AND 3, v.total_orders,0)) ord03
  FROM gl0 g JOIN nushop.gc_view_3 v ON v.seller_id=g.seller_id GROUP BY 1),
base AS (
  SELECT g.*, a.gc_id, DATE_DIFF(CURRENT_DATE(), g.gd, ISOWEEK) we,
    IF(s.s1>=3000,1,0) r1, IF(s.s2>=3000,1,0) r2, IF(s.s3>=3000,1,0) r3, s.rto03, s.ord03
  FROM gl0 g JOIN gcat a USING(seller_id) JOIN core c ON c.uid=a.gc_id LEFT JOIN spw s USING(seller_id)),
roles AS (
  SELECT _id uid, CASE WHEN _id IN __GC_IDS__ THEN 'GC' ELSE 'KAM' END role FROM nushop.users
  WHERE (LOWER(role) LIKE '%key-account-manager%' AND NOT REGEXP_CONTAINS(LOWER(CONCAT(COALESCE(first_name,''),' ',COALESCE(last_name,''))), r'\bbot\b|dummy|tech team|\btest')) OR _id IN __GC_IDS__
     OR LOWER(role) LIKE '%key-account-operations-manager%' OR LOWER(role) LIKE '%seller-management-expert%'),
tk AS (
  SELECT b.seller_id, t.id, t.type, t.sub_type, t.title, t.created_at, t.completed_at, t.completion_date, t.sla_in_min,
    DATE_DIFF(DATE(t.created_at,'Asia/Kolkata'), b.gd, DAY) rd,
    DATE_DIFF(DATE(t.completed_at,'Asia/Kolkata'), b.gd, DAY) cdd,
    COALESCE(u.role,'O') role
  FROM base b JOIN (SELECT id, seller_id, type, sub_type, title, created_at, completed_at, completion_date, sla_in_min, assignee
                    FROM nushop.workboard_tasks WHERE DATE(created_at) >= DATE_SUB(CURRENT_DATE(), INTERVAL 150 DAY)
                      AND seller_id IN (SELECT seller_id FROM base)) t ON t.seller_id=b.seller_id
  LEFT JOIN roles u ON u.uid=t.assignee
  WHERE DATE_DIFF(DATE(t.created_at,'Asia/Kolkata'), b.gd, DAY) BETWEEN -14 AND 27),
tl AS (
  SELECT *, CASE
    WHEN role='GC' AND type='callback' AND sub_type='schedule_call' AND title LIKE '%Seller Requested Callback at%' THEN 'cb'
    WHEN role='GC' AND type='seller_callback_management' AND sub_type!='seller_callback_overdue_sub_task' THEN 'cb'
    WHEN role='GC' AND type='callback' AND sub_type='early_retention_call' THEN 'ret'
    WHEN role='GC' AND type='troubleshoot_action' AND sub_type='troubleshoot_sop' THEN 'tss'
    WHEN role='GC' AND type='seller_poc_handover' THEN 'poc'
    WHEN role='GC' AND type='other_request' AND title LIKE '[Post-call]%' THEN 'com'
    -- churn-processing tasks (TTS churn calls, bank / payment verification, closure requests) are work on
    -- sellers already leaving; they would make prompt KAM work look like a churn signal
    WHEN role='KAM' AND type!='notification' AND IFNULL(sub_type,'')!='seller_callback_overdue_sub_task'
         AND type NOT LIKE '%churn%' AND IFNULL(sub_type,'') NOT LIKE '%churn%' THEN 'kam'
  END k FROM tk),
td AS (
  SELECT *, CASE
      WHEN k='cb' AND sub_type='schedule_call' THEN TIMESTAMP_ADD(completion_date, INTERVAL 120 MINUTE)
      WHEN k='tss' THEN TIMESTAMP_ADD(created_at, INTERVAL 48 HOUR)
      WHEN sub_type='seller_callback_primary_task' AND completion_date IS NOT NULL THEN completion_date
      WHEN sla_in_min IS NULL THEN NULL
      WHEN k IN ('ret','poc','com','cb') AND completion_date > TIMESTAMP_ADD(created_at, INTERVAL sla_in_min MINUTE)
           AND completion_date <= TIMESTAMP_ADD(TIMESTAMP_ADD(created_at, INTERVAL sla_in_min MINUTE), INTERVAL 48 HOUR) THEN completion_date
      ELSE TIMESTAMP_ADD(created_at, INTERVAL sla_in_min MINUTE) END due
  FROM tl),
tsc AS (
  SELECT *, CASE WHEN due IS NULL THEN 'na'
      WHEN completed_at IS NOT NULL AND completed_at <= due THEN 'ok'
      WHEN completed_at IS NOT NULL THEN 'late'
      WHEN CURRENT_TIMESTAMP() > due THEN 'late' ELSE 'pend' END oc,
    sub_type IN ('ad_account_suspension','ad_account_blocked','business_manager_verification','business_manager_restricted',
      'pixel_inactive','page_restricted','ad_account_hacked','business_manager_access','account_restricted',
      'account_permanently_restricted','page_unpublished','ad_account_has_limit') is_blk,
    type IN ('shipping_operations','shipping_dispute','hit_seller_shipping_issues') AND IFNULL(sub_type,'')!='seller_first_pickup' is_ship
  FROM td),
tagg AS (
  SELECT seller_id,
    COUNTIF(k IN ('cb','ret','tss','poc','com') AND rd BETWEEN 0 AND 20 AND oc IN ('ok','late')) gc_due,
    COUNTIF(k IN ('cb','ret','tss','poc','com') AND rd BETWEEN 0 AND 20 AND oc='ok') gc_ok,
    COUNTIF(k='cb' AND rd BETWEEN 0 AND 20 AND oc IN ('ok','late')) cb_due,
    COUNTIF(k='cb' AND rd BETWEEN 0 AND 20 AND oc='ok') cb_ok,
    COUNTIF(k='ret' AND rd BETWEEN 7 AND 20 AND oc='ok') ret_ok,
    COUNTIF(k='tss' AND rd BETWEEN 0 AND 20) tss_n,
    COUNTIF(k='tss' AND rd BETWEEN 0 AND 20 AND oc='ok') tss_ok,
    COUNTIF(k='com' AND rd BETWEEN 0 AND 20) com_n,
    COUNTIF(k='com' AND rd BETWEEN 0 AND 20 AND oc='ok') com_ok,
    COUNTIF(k='poc' AND rd BETWEEN 0 AND 27 AND oc IN ('ok','late')) poc_n,
    COUNTIF(k='poc' AND rd BETWEEN 0 AND 27 AND oc='ok') poc_ok,
    COUNTIF(k='kam' AND rd BETWEEN 0 AND 20 AND oc IN ('ok','late')) kam_due,
    COUNTIF(k='kam' AND rd BETWEEN 0 AND 20 AND oc='ok') kam_ok,
    COUNTIF(type='go_live_call' AND completed_at IS NOT NULL AND cdd <= 13) kam_glc,
    COUNTIF(type='account_dashboard' AND sub_type IN ('dashboard_training_or_query_or_concern','dashboard_not_working_properly') AND rd BETWEEN 0 AND 27) dash_q,
    COUNTIF(sub_type='payment_gateway_integration_in_website' AND rd BETWEEN -14 AND 27) pg_t,
    COUNTIF(type='finance_payments' AND rd BETWEEN 0 AND 27) fin_t,
    COUNTIF(type IN ('catalogue_website','catalogue') AND rd BETWEEN 0 AND 27) web_n,
    COUNTIF(type IN ('catalogue_website','catalogue') AND rd BETWEEN 0 AND 27 AND completed_at IS NOT NULL AND TIMESTAMP_DIFF(completed_at, created_at, HOUR) <= 48) web_48,
    COUNTIF(is_blk AND rd BETWEEN 0 AND 20) blk_n,
    COUNTIF(is_blk AND rd BETWEEN 0 AND 20 AND completed_at IS NOT NULL AND TIMESTAMP_DIFF(completed_at, created_at, HOUR) <= 48) blk_48,
    COUNTIF(is_blk AND rd BETWEEN 0 AND 20 AND (completed_at IS NULL OR cdd > 27)) blk_open,
    COUNTIF(is_ship AND rd BETWEEN 0 AND 27) ship_n,
    COUNTIF(is_ship AND rd BETWEEN 0 AND 27 AND completed_at IS NOT NULL AND TIMESTAMP_DIFF(completed_at, created_at, HOUR) <= 48) ship_48,
    COUNTIF(type='leadership_support_escalation' AND rd BETWEEN 0 AND 27) esc_n
  FROM tsc GROUP BY 1),
rep AS (
  SELECT seller_id, IF(COUNTIF(c>=2)>0,1,0) rep FROM (
    SELECT seller_id, sub_type, COUNT(*) c FROM tk
    WHERE rd BETWEEN 0 AND 27 AND type IN ('account_dashboard','catalogue_website','shipping_operations','shipping_dispute',
      'finance_payments','facebook_ad_account','urgent_performance_issue','marketing_rto_profit')
    GROUP BY 1,2) GROUP BY 1),
sos AS (
  SELECT b.seller_id, COUNT(*) n FROM base b JOIN nushop.seller_app_requests r ON r.seller_id=b.seller_id
  WHERE r.request_type IN ('sos','leadership_escalation') AND DATE(r.created_at) >= DATE_SUB(CURRENT_DATE(), INTERVAL 150 DAY)
    AND DATE_DIFF(DATE(r.created_at,'Asia/Kolkata'), b.gd, DAY) BETWEEN 0 AND 27 GROUP BY 1),
ats AS (
  SELECT a.seller_id, MAX(IF(a.total_runs>0 AND DATE(a.created_at) <= DATE_ADD(b.gd, INTERVAL 20 DAY),1,0)) ran
  FROM base b JOIN nushop.auto_ts_sellers a ON a.seller_id=b.seller_id GROUP BY 1),
x AS (
  SELECT b.*, COALESCE(t.gc_due,0) gc_due, COALESCE(t.gc_ok,0) gc_ok, COALESCE(t.cb_due,0) cb_due, COALESCE(t.cb_ok,0) cb_ok,
    COALESCE(t.ret_ok,0) ret_ok, COALESCE(t.tss_n,0) tss_n, COALESCE(t.tss_ok,0) tss_ok, COALESCE(t.com_n,0) com_n, COALESCE(t.com_ok,0) com_ok,
    COALESCE(t.poc_n,0) poc_n, COALESCE(t.poc_ok,0) poc_ok, COALESCE(t.kam_due,0) kam_due, COALESCE(t.kam_ok,0) kam_ok,
    COALESCE(t.kam_glc,0) kam_glc, COALESCE(t.dash_q,0) dash_q, COALESCE(t.pg_t,0) pg_t, COALESCE(t.fin_t,0) fin_t,
    COALESCE(t.web_n,0) web_n, COALESCE(t.web_48,0) web_48, COALESCE(t.blk_n,0) blk_n, COALESCE(t.blk_48,0) blk_48,
    COALESCE(t.blk_open,0) blk_open, COALESCE(t.ship_n,0) ship_n, COALESCE(t.ship_48,0) ship_48,
    COALESCE(t.esc_n,0)+COALESCE(s.n,0) esc, COALESCE(r.rep,0) rep, COALESCE(a.ran,0) ats_ran
  FROM base b LEFT JOIN tagg t USING(seller_id) LEFT JOIN rep r USING(seller_id) LEFT JOIN sos s USING(seller_id) LEFT JOIN ats a USING(seller_id)),
-- one entry per metric: num / den for the weekly value, flag = 1 good state / 0 bad state / NULL not applicable
sm AS (
  SELECT gw, we, r3, [
    STRUCT('g_sla' AS m, CAST(gc_ok AS FLOAT64) AS num, CAST(gc_due AS FLOAT64) AS den, IF(gc_due>0, IF(gc_ok=gc_due,1,0), NULL) AS flag),
    STRUCT('g_cb', cb_ok, cb_due, IF(cb_due>0, IF(cb_ok=cb_due,1,0), NULL)),
    STRUCT('g_chk', IF(ret_ok>0,1,0), 1, IF(ret_ok>0,1,0)),
    STRUCT('g_poc', poc_ok, poc_n, IF(poc_n>0, IF(poc_ok=poc_n,1,0), NULL)),
    STRUCT('g_com', IF(com_n>0,1,0), 1, IF(com_n>0,1,0)),
    STRUCT('g_comok', com_ok, com_n, IF(com_n>0, IF(com_ok=com_n,1,0), NULL)),
    STRUCT('k_glc', IF(kam_glc>0,1,0), 1, IF(kam_glc>0,1,0)),
    STRUCT('k_dash', IF(dash_q>0,1,0), 1, IF(dash_q>0,0,1)),
    STRUCT('k_sla', kam_ok, kam_due, IF(kam_due>0, IF(kam_ok=kam_due,1,0), NULL)),
    STRUCT('k_rep', rep, 1, 1-rep),
    STRUCT('k_esc', IF(esc>0,1,0), 1, IF(esc>0,0,1)),
    STRUCT('k_fin', IF(fin_t>0,1,0), 1, IF(fin_t>0,0,1)),
    STRUCT('k_web', web_48, web_n, IF(web_n>0, IF(web_48=web_n,1,0), NULL)),
    STRUCT('k_pg', IF(pg_t>0,1,0), 1, IF(pg_t>0,0,1)),
    STRUCT('a_blk', IF(blk_n>0,1,0), 1, IF(blk_n>0,0,1)),
    STRUCT('a_48', blk_48, blk_n, IF(blk_n>0, IF(blk_48=blk_n,1,0), NULL)),
    STRUCT('a_open', IF(blk_open>0,1,0), IF(blk_n>0,1,0), IF(blk_n>0, IF(blk_open>0,0,1), NULL)),
    STRUCT('t_cov', IF(tss_n>0 OR ats_ran>0,1,0), 1, IF(tss_n>0 OR ats_ran>0,1,0)),
    STRUCT('t_sla', tss_ok, tss_n, IF(tss_n>0, IF(tss_ok=tss_n,1,0), NULL)),
    STRUCT('p_shipt', IF(ship_n>0,1,0), 1, IF(ship_n>0,0,1)),
    STRUCT('p_ship48', ship_48, ship_n, IF(ship_n>0, IF(ship_48=ship_n,1,0), NULL))
  ] mx FROM x)
,
lg AS (SELECT s.gw, s.we, s.r3, mm.* FROM sm s, UNNEST(s.mx) mm)
SELECT gw, m, MAX(we) we, ROUND(SUM(num),2) num, ROUND(SUM(den),2) den,
  COUNTIF(flag=1 AND we>3) nw, COUNTIF(flag=1 AND we>3 AND r3=1) rw,
  COUNTIF(flag=0 AND we>3) nwo, COUNTIF(flag=0 AND we>3 AND r3=1) rwo
FROM lg GROUP BY gw, m ORDER BY gw, m
"""

SUMMARY_CALLS_SQL = r"""
WITH
-- Late ramp. A seller already spending on HIT long before their first >Rs1000 week never
-- "went live" that week; they just crossed a line. Measured 2026-W36..W49: 3,328 of 3,349
-- go-lives cleared Rs1000 within one ISO week of their first Rs100 week, 21 took two to four,
-- and 8 took longer. Those 8 land in a cohort months after they started, and -- because the
-- GC/GM cutoff below is the first Rs100 DAY, not the Rs1000 week -- they are credited to
-- whoever held them back then. Example: ZUNASIKA (699c16f724d180a241b2e5a3), a seller since
-- Feb 2026 spending Rs50-850 a week from June, first Rs1000 week 2026-W45, GM attributed to
-- the Mar-2026 holder though the account moved on in Sep. Four ISO weeks is the cut: it keeps
-- every plausible slow first month and drops only the 8.
late_ramp AS (
  SELECT seller_id FROM nushop.gc_view_3 WHERE team_mapping='HIT' GROUP BY 1
  HAVING DATE_DIFF(MIN(IF(marketing_spend>1000,start_date,NULL)),
                   MIN(IF(marketing_spend>=100,start_date,NULL)), ISOWEEK) > 4
),
core AS (
  -- card 12101 reads csv_upload.core_gc_mapping; core GCs only (team_mapping = core_gc)
  SELECT DISTINCT COALESCE(NULLIF(TRIM(m.user_id),''), u._id) uid
  FROM csv_upload.core_gc_mapping m LEFT JOIN nushop.users u ON LOWER(TRIM(u.email))=LOWER(TRIM(m.core_gc_email_id))
  WHERE LOWER(m.team_mapping)='core_gc'),
gl0 AS (
  SELECT seller_id, MIN(start_date) gl, DATE_TRUNC(MIN(start_date),ISOWEEK) gd, FORMAT_DATE('%G-W%V', MIN(start_date)) gw
  FROM nushop.gc_view_3 WHERE marketing_spend>1000 AND team_mapping='HIT' AND seller_id NOT IN (SELECT seller_id FROM late_ramp) GROUP BY 1
  HAVING MIN(start_date) >= DATE_TRUNC(DATE_SUB(CURRENT_DATE(), INTERVAL 18 WEEK), ISOWEEK) AND DATE_TRUNC(MIN(start_date),ISOWEEK) < DATE_TRUNC(CURRENT_DATE(),ISOWEEK)),
-- GC on the go-live date from analytics.seller_poc_timeline
gcat AS (
  SELECT g.seller_id, ARRAY_AGG(t.poc_id ORDER BY t.start_date DESC LIMIT 1)[OFFSET(0)] gc_id
  FROM gl0 g JOIN analytics.seller_poc_timeline t ON t.seller_id=g.seller_id AND t.poc_type='Growth Consultant'
   AND DATE(t.start_date) <= DATE_ADD(g.gl, INTERVAL 6 DAY) AND (t.end_date IS NULL OR DATE(t.end_date) >= g.gl)
  GROUP BY 1),
spw AS (
  SELECT g.seller_id,
    SUM(IF(DATE_DIFF(v.start_date,g.gl,ISOWEEK)=1, v.marketing_spend,0)) s1,
    SUM(IF(DATE_DIFF(v.start_date,g.gl,ISOWEEK)=2, v.marketing_spend,0)) s2,
    SUM(IF(DATE_DIFF(v.start_date,g.gl,ISOWEEK)=3, v.marketing_spend,0)) s3,
    SUM(IF(DATE_DIFF(v.start_date,g.gl,ISOWEEK) BETWEEN 0 AND 3, v.rtos,0)) rto03,
    SUM(IF(DATE_DIFF(v.start_date,g.gl,ISOWEEK) BETWEEN 0 AND 3, v.total_orders,0)) ord03
  FROM gl0 g JOIN nushop.gc_view_3 v ON v.seller_id=g.seller_id GROUP BY 1),
base AS (
  SELECT g.*, a.gc_id, DATE_DIFF(CURRENT_DATE(), g.gd, ISOWEEK) we,
    IF(s.s1>=3000,1,0) r1, IF(s.s2>=3000,1,0) r2, IF(s.s3>=3000,1,0) r3, s.rto03, s.ord03
  FROM gl0 g JOIN gcat a USING(seller_id) JOIN core c ON c.uid=a.gc_id LEFT JOIN spw s USING(seller_id)),
ec AS (
  SELECT e.seller_id, DATE(e.created_at,'Asia/Kolkata') d, e.duration,
    NULLIF(SAFE_CAST(JSON_VALUE(e.call_quality_score,'$.seller_satisfaction') AS FLOAT64),-1) sat
  FROM nushop.exotel_call_details e
  WHERE e.created_at >= TIMESTAMP(DATE_SUB(CURRENT_DATE(), INTERVAL 140 DAY)) AND e.seller_id IN (SELECT seller_id FROM base)
    AND (e.user_id IN __GC_IDS__)),
calls AS (
  SELECT b.seller_id,
    COUNTIF(DATE_DIFF(e.d,b.gd,DAY) BETWEEN 0 AND 20) att02,
    COUNTIF(DATE_DIFF(e.d,b.gd,DAY) BETWEEN 0 AND 20 AND e.duration>0) conn02,
    COUNTIF(DATE_DIFF(e.d,b.gd,DAY) BETWEEN 7 AND 13 AND e.duration>0) conn_w1,
    COUNTIF(DATE_DIFF(e.d,b.gd,DAY) BETWEEN 0 AND 20 AND e.duration>0 AND e.sat IS NOT NULL) q_n,
    SUM(IF(DATE_DIFF(e.d,b.gd,DAY) BETWEEN 0 AND 20 AND e.duration>0, e.sat, NULL)) q_sum
  FROM base b JOIN ec e ON e.seller_id=b.seller_id GROUP BY 1),
gch AS (
  SELECT b.seller_id, COUNT(DISTINCT t.poc_id) n_new
  FROM base b JOIN analytics.seller_poc_timeline t ON t.seller_id=b.seller_id AND t.poc_type='Growth Consultant'
  JOIN core cc ON cc.uid=t.poc_id   -- core GC to core GC only: moves to revival/hypercare follow a pause, so they are excluded
  WHERE DATE(t.start_date) > DATE_ADD(b.gl, INTERVAL 6 DAY) AND DATE(t.start_date) <= DATE_ADD(b.gd, INTERVAL 27 DAY)
    AND t.poc_id != b.gc_id
  GROUP BY 1),
arm AS (
  SELECT seller_id, CASE WHEN a.status IN ('active','paused','graduated') OR IFNULL(a.flags,'') LIKE '%manually_moved_to_control%' THEN 1
    WHEN a.status='control' THEN 0 END auto
  FROM (SELECT seller_id, ARRAY_AGG(STRUCT(status, flags) ORDER BY updated_at DESC LIMIT 1)[OFFSET(0)] a
        FROM nushop.auto_ts_sellers WHERE seller_id IN (SELECT seller_id FROM base) GROUP BY 1)),
pev AS (
  SELECT se.session_id, se.event, COALESCE(REGEXP_EXTRACT(se.actor,r'^guest-([0-9a-f]{24})-'), REGEXP_EXTRACT(se.actor,r'^([0-9a-f]{24})$')) eid
  FROM meet_service.session_events se WHERE se.use_case_key='pre_live_call' AND DATE(se.created_at) >= '2026-08-20'),
psess AS (
  SELECT p.session_id, MAX(IF(REGEXP_CONTAINS(u.role, r'(^|,)\s*seller\s*(,|$)'), p.eid, NULL)) sid,
    COUNTIF(p.event='participant_joined' AND REGEXP_CONTAINS(u.role, r'(^|,)\s*seller\s*(,|$)'))>0 sj
  FROM pev p LEFT JOIN nushop.users u ON u._id=p.eid GROUP BY 1),
pq AS (
  SELECT session_id, AVG(SAFE_CAST(REGEXP_EXTRACT(CAST(call_scoring AS STRING), r"['\"]final_score['\"]:\s*(-?[0-9.]+)") AS FLOAT64)) q
  FROM meet_service.recordings WHERE created_at >= TIMESTAMP('2026-08-20') GROUP BY 1),
pl AS (SELECT s.sid seller_id, MAX(IF(s.sj,1,0)) pl_join, AVG(pq.q) pl_q
  FROM psess s LEFT JOIN pq USING(session_id) WHERE s.sid IS NOT NULL GROUP BY 1),
x AS (
  SELECT b.*, COALESCE(c.att02,0) att02, COALESCE(c.conn02,0) conn02, COALESCE(c.conn_w1,0) conn_w1,
    COALESCE(c.q_n,0) q_n, COALESCE(c.q_sum,0) q_sum, IF(g.n_new>0,1,0) gc_chg, ar.auto,
    IF(b.gd >= DATE '2026-08-17',1,0) pl_on, COALESCE(pl.pl_join,0) pl_join, pl.pl_q
  FROM base b LEFT JOIN calls c USING(seller_id) LEFT JOIN gch g USING(seller_id) LEFT JOIN arm ar USING(seller_id) LEFT JOIN pl USING(seller_id)),
sm AS (
  SELECT gw, we, r3, [
    STRUCT('g_pl' AS m, CAST(pl_join*pl_on AS FLOAT64) AS num, CAST(pl_on AS FLOAT64) AS den, IF(pl_on=1, pl_join, NULL) AS flag),
    STRUCT('g_plq', COALESCE(pl_q,0), IF(pl_q IS NULL,0,1), IF(pl_q IS NULL, NULL, IF(pl_q>=40,1,0))),
    STRUCT('g_w1call', IF(conn_w1>0,1,0), 1, IF(conn_w1>0,1,0)),
    STRUCT('g_conn', conn02, 1, IF(conn02>=10,1,0)),
    STRUCT('g_att', att02, 1, NULL),
    STRUCT('g_q', q_sum, q_n, IF(q_n>0, IF(q_sum/q_n>=65,1,0), NULL)),
    STRUCT('g_gcchg', gc_chg, 1, 1-gc_chg),
    STRUCT('t_auto', IF(auto=1,1,0), IF(auto IS NULL,0,1), auto)
  ] mx FROM x)
,
lg AS (SELECT s.gw, s.we, s.r3, mm.* FROM sm s, UNNEST(s.mx) mm)
SELECT gw, m, MAX(we) we, ROUND(SUM(num),2) num, ROUND(SUM(den),2) den,
  COUNTIF(flag=1 AND we>3) nw, COUNTIF(flag=1 AND we>3 AND r3=1) rw,
  COUNTIF(flag=0 AND we>3) nwo, COUNTIF(flag=0 AND we>3 AND r3=1) rwo
FROM lg GROUP BY gw, m ORDER BY gw, m
"""

SUMMARY_PERF_SQL = r"""
WITH
-- Late ramp. A seller already spending on HIT long before their first >Rs1000 week never
-- "went live" that week; they just crossed a line. Measured 2026-W36..W49: 3,328 of 3,349
-- go-lives cleared Rs1000 within one ISO week of their first Rs100 week, 21 took two to four,
-- and 8 took longer. Those 8 land in a cohort months after they started, and -- because the
-- GC/GM cutoff below is the first Rs100 DAY, not the Rs1000 week -- they are credited to
-- whoever held them back then. Example: ZUNASIKA (699c16f724d180a241b2e5a3), a seller since
-- Feb 2026 spending Rs50-850 a week from June, first Rs1000 week 2026-W45, GM attributed to
-- the Mar-2026 holder though the account moved on in Sep. Four ISO weeks is the cut: it keeps
-- every plausible slow first month and drops only the 8.
late_ramp AS (
  SELECT seller_id FROM nushop.gc_view_3 WHERE team_mapping='HIT' GROUP BY 1
  HAVING DATE_DIFF(MIN(IF(marketing_spend>1000,start_date,NULL)),
                   MIN(IF(marketing_spend>=100,start_date,NULL)), ISOWEEK) > 4
),
core AS (
  -- card 12101 reads csv_upload.core_gc_mapping; core GCs only (team_mapping = core_gc)
  SELECT DISTINCT COALESCE(NULLIF(TRIM(m.user_id),''), u._id) uid
  FROM csv_upload.core_gc_mapping m LEFT JOIN nushop.users u ON LOWER(TRIM(u.email))=LOWER(TRIM(m.core_gc_email_id))
  WHERE LOWER(m.team_mapping)='core_gc'),
gl0 AS (
  SELECT seller_id, MIN(start_date) gl, DATE_TRUNC(MIN(start_date),ISOWEEK) gd, FORMAT_DATE('%G-W%V', MIN(start_date)) gw
  FROM nushop.gc_view_3 WHERE marketing_spend>1000 AND team_mapping='HIT' AND seller_id NOT IN (SELECT seller_id FROM late_ramp) GROUP BY 1
  HAVING MIN(start_date) >= DATE_TRUNC(DATE_SUB(CURRENT_DATE(), INTERVAL 18 WEEK), ISOWEEK) AND DATE_TRUNC(MIN(start_date),ISOWEEK) < DATE_TRUNC(CURRENT_DATE(),ISOWEEK)),
-- GC on the go-live date from analytics.seller_poc_timeline
gcat AS (
  SELECT g.seller_id, ARRAY_AGG(t.poc_id ORDER BY t.start_date DESC LIMIT 1)[OFFSET(0)] gc_id
  FROM gl0 g JOIN analytics.seller_poc_timeline t ON t.seller_id=g.seller_id AND t.poc_type='Growth Consultant'
   AND DATE(t.start_date) <= DATE_ADD(g.gl, INTERVAL 6 DAY) AND (t.end_date IS NULL OR DATE(t.end_date) >= g.gl)
  GROUP BY 1),
spw AS (
  SELECT g.seller_id,
    SUM(IF(DATE_DIFF(v.start_date,g.gl,ISOWEEK)=1, v.marketing_spend,0)) s1,
    SUM(IF(DATE_DIFF(v.start_date,g.gl,ISOWEEK)=2, v.marketing_spend,0)) s2,
    SUM(IF(DATE_DIFF(v.start_date,g.gl,ISOWEEK)=3, v.marketing_spend,0)) s3,
    SUM(IF(DATE_DIFF(v.start_date,g.gl,ISOWEEK) BETWEEN 0 AND 3, v.rtos,0)) rto03,
    SUM(IF(DATE_DIFF(v.start_date,g.gl,ISOWEEK) BETWEEN 0 AND 3, v.total_orders,0)) ord03
  FROM gl0 g JOIN nushop.gc_view_3 v ON v.seller_id=g.seller_id GROUP BY 1),
base AS (
  SELECT g.*, a.gc_id, DATE_DIFF(CURRENT_DATE(), g.gd, ISOWEEK) we,
    IF(s.s1>=3000,1,0) r1, IF(s.s2>=3000,1,0) r2, IF(s.s3>=3000,1,0) r3, s.rto03, s.ord03
  FROM gl0 g JOIN gcat a USING(seller_id) JOIN core c ON c.uid=a.gc_id LEFT JOIN spw s USING(seller_id)),
oi AS (
  SELECT seller_id, createdat, awb_no, seller_last_status, in_house_status,
    selling_price*quantity+cod_charge+delivery_fees-total_discount gmv
  FROM nushop.orderitems WHERE DATE(createdat) >= DATE_SUB(CURRENT_DATE(), INTERVAL 140 DAY) AND seller_id IN (SELECT seller_id FROM base)),
ord AS (
  SELECT b.seller_id,
    COUNTIF(DATE_DIFF(DATE(oi.createdat,'Asia/Kolkata'), b.gd, DAY) BETWEEN 0 AND 13) o01,
    SUM(oi.gmv) gmv02
  FROM base b JOIN oi ON oi.seller_id=b.seller_id
  WHERE oi.seller_last_status NOT IN ('initiated','enqueued','invalid') AND oi.awb_no!='None' AND oi.in_house_status!='awb_expired'
    AND DATE_DIFF(DATE(oi.createdat,'Asia/Kolkata'), b.gd, DAY) BETWEEN 0 AND 20 GROUP BY 1),
fb AS (
  SELECT b.seller_id, SUM(f.spend) fb02 FROM base b JOIN
    (SELECT seller_id, spend_date, spend FROM fb_marketings.fb_marketing_insights
     WHERE breakdown_key IS NULL AND DATE(spend_date) >= DATE_SUB(CURRENT_DATE(), INTERVAL 140 DAY) AND seller_id IN (SELECT seller_id FROM base)) f
    ON f.seller_id=b.seller_id
  WHERE DATE_DIFF(DATE(f.spend_date,'Asia/Kolkata'), b.gd, DAY) BETWEEN 0 AND 20 GROUP BY 1),
ship AS (
  SELECT b.seller_id, COUNT(DISTINCT t.awb_no) awbs,
    COUNT(DISTINCT IF(DATE(t.pickup_date)<=DATE(t.created_at)+1, t.awb_no, NULL)) d0d1,
    SUM(DATE_DIFF(DATE(t.created_at,'Asia/Kolkata'), DATE(oi.createdat,'Asia/Kolkata'), DAY)) lag_sum, COUNT(*) lag_n
  FROM base b JOIN oi ON oi.seller_id=b.seller_id
  JOIN (SELECT awb_no, created_at, pickup_date, clickpost_unified_status FROM nushop.tpl_master_data
        WHERE DATE(created_at) >= DATE_SUB(CURRENT_DATE(), INTERVAL 140 DAY)) t ON t.awb_no=oi.awb_no
  WHERE oi.seller_last_status NOT IN ('initiated','enqueued','invalid','cancelled','cancel_initiated')
    AND oi.awb_no!='None' AND COALESCE(t.clickpost_unified_status,'')!='Cancelled'
    AND DATE_DIFF(DATE(oi.createdat,'Asia/Kolkata'), b.gd, DAY) BETWEEN 0 AND 20 GROUP BY 1),
-- offer and source: the dashboard's lead rule (latest lead with a real offer, else latest with any value)
sfl AS (
  SELECT REGEXP_REPLACE(TRIM(Seller_ID__c),r'^"|"$','') seller_id, TRIM(Source__c) src, TRIM(Offers__c) o,
    COALESCE(DATE(TIMESTAMP(Website_Form_Filled_D_T__c),'Asia/Kolkata'),DATE(TIMESTAMP(CreatedDate),'Asia/Kolkata')) d,
    TIMESTAMP(CreatedDate) c
  FROM `blitzscale-prod-project.salesforce.Lead`
  WHERE Seller_ID__c IS NOT NULL AND LOWER(TRIM(Seller_ID__c)) NOT IN ('na','n/a','null','')),
sfl_latest AS (SELECT seller_id, src FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY seller_id ORDER BY d DESC, c DESC) rn FROM sfl) WHERE rn=1),
sfl_offer AS (SELECT seller_id, o FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY seller_id ORDER BY d DESC, c DESC) rn FROM sfl
  WHERE o IS NOT NULL AND o NOT IN ('','NA')) WHERE rn=1),
lead AS (
  SELECT l.seller_id, IF(l.src='FOS',1,0) fos,
    CASE WHEN f.o IN ('2K+5K','₹2K Deposit + ₹5K Marketing','5K+5K','₹5K Deposit + ₹5K Marketing') THEN 'bad'
         WHEN f.o IN ('Zero(0) SD','0% Commission 1st Month','0% Commission for First 30 Days','5k SD post 15k Spend',
                      '₹5K Credit After ₹15K Spend','5k+0% Commission','₹5K Credit + 0% Commission Combo',
                      -- owner override 2026-11-13, see GB_FORCE_GOOD in index.html
                      '10K+5K','₹10K Deposit + ₹5K Marketing','15K+10K','₹15K Deposit + ₹10K Marketing') THEN 'good'
         WHEN f.o IN ('5k SD post 10k Spend','₹5K Credit After ₹10K Spend') THEN 'unclear'
         ELSE 'none' END og
  FROM sfl_latest l LEFT JOIN sfl_offer f USING(seller_id)),
x AS (
  SELECT b.*, COALESCE(o.o01,0) o01, COALESCE(o.gmv02,0) gmv02, COALESCE(f.fb02,0) fb02,
    COALESCE(sh.awbs,0) awbs, COALESCE(sh.d0d1,0) d0d1, COALESCE(sh.lag_sum,0) lag_sum, COALESCE(sh.lag_n,0) lag_n,
    COALESCE(ld.og,'none') og, COALESCE(ld.fos,0) fos
  FROM base b LEFT JOIN ord o USING(seller_id) LEFT JOIN fb f USING(seller_id) LEFT JOIN ship sh USING(seller_id) LEFT JOIN lead ld USING(seller_id)),
sm AS (
  SELECT gw, we, r3, [
    STRUCT('o_n' AS m, 1.0 AS num, 0.0 AS den, CAST(NULL AS INT64) AS flag),
    STRUCT('o_w1', IF(we>1,r1,0), IF(we>1,1,0), NULL),
    STRUCT('o_w2', IF(we>2,r2,0), IF(we>2,1,0), NULL),
    STRUCT('o_w3', IF(we>3,r3,0), IF(we>3,1,0), NULL),
    STRUCT('o_c12', IF(we>2 AND r1=1,r2,0), IF(we>2,r1,0), NULL),
    STRUCT('o_c23', IF(we>3 AND r2=1,r3,0), IF(we>3,r2,0), NULL),
    STRUCT('z_zero', IF(o01=0,1,0), 1, IF(o01=0,0,1)),
    STRUCT('z_sgmv', fb02, gmv02, IF(gmv02>0 AND fb02/gmv02<=0.35,1,0)),
    STRUCT('z_rto', rto03, ord03, IF(ord03>0, IF(rto03/ord03<=0.40,1,0), NULL)),
    STRUCT('p_d01', d0d1, awbs, IF(awbs>0, IF(d0d1/awbs>=0.70,1,0), NULL)),
    STRUCT('p_lag', lag_sum, lag_n, IF(lag_n>0, IF(lag_sum/lag_n<=1,1,0), NULL)),
    STRUCT('l_bad', IF(og='bad',1,0), 1, IF(og='bad',0,1)),
    STRUCT('l_none', IF(og='none',1,0), 1, NULL),
    STRUCT('l_fos', fos, 1, 1-fos),
    STRUCT('l_w3good', IF(og IN ('good','none') AND we>3, r3, 0), IF(og IN ('good','none') AND we>3, 1, 0), NULL),
    STRUCT('l_w3bad', IF(og='bad' AND we>3, r3, 0), IF(og='bad' AND we>3, 1, 0), NULL),
    STRUCT('l_c12good', IF(og IN ('good','none') AND we>2 AND r1=1, r2, 0), IF(og IN ('good','none') AND we>2, r1, 0), NULL),
    STRUCT('l_c12bad', IF(og='bad' AND we>2 AND r1=1, r2, 0), IF(og='bad' AND we>2, r1, 0), NULL)
  ] mx FROM x),
-- spread of W3 retention across core GCs: each go-live week with the three before it, GCs with 5+ go-lives
wk AS (SELECT DISTINCT gw, gd FROM base WHERE we>3),
gcr AS (
  SELECT w.gw, b.gc_id, AVG(b.r3) r, COUNT(*) n FROM wk w JOIN base b ON b.gd BETWEEN DATE_SUB(w.gd, INTERVAL 21 DAY) AND w.gd
  GROUP BY 1,2 HAVING n>=5),
spread AS (
  SELECT gw, 't_gciqr' m, 99 we, ROUND(100*(APPROX_QUANTILES(r,4)[OFFSET(3)]-APPROX_QUANTILES(r,4)[OFFSET(1)]),2) num, 1.0 den,
    COUNT(*) nw, 0 rw, 0 nwo, 0 rwo FROM gcr GROUP BY gw)
,
lg AS (SELECT s.gw, s.we, s.r3, mm.* FROM sm s, UNNEST(s.mx) mm)
SELECT gw, m, MAX(we) we, ROUND(SUM(num),2) num, ROUND(SUM(den),2) den,
  COUNTIF(flag=1 AND we>3) nw, COUNTIF(flag=1 AND we>3 AND r3=1) rw,
  COUNTIF(flag=0 AND we>3) nwo, COUNTIF(flag=0 AND we>3 AND r3=1) rwo
FROM lg GROUP BY gw, m
UNION ALL SELECT * FROM spread
ORDER BY 1, 2
"""


def parse_summary(csv_texts):
    """Long rows from the three SUMMARY queries ->
    {"from", "weeks": [...], "we": {gw: weeks elapsed}, "n": {gw: core GC go-lives},
     "rows": {metric: {gw: [num, den, nw, rw, nwo, rwo]}}}"""
    rows, we, n, weeks = {}, {}, {}, set()
    for text in csv_texts:
        for r in csvmod.DictReader(io.StringIO(text)):
            gw, m = (r.get("gw") or "").strip(), (r.get("m") or "").strip()
            if not gw or not m:
                continue
            def f(k):
                try:
                    return float(r.get(k) or 0)
                except ValueError:
                    return 0.0
            rows.setdefault(m, {})[gw] = [round(f("num"), 2), round(f("den"), 2),
                                          int(f("nw")), int(f("rw")), int(f("nwo")), int(f("rwo"))]
            weeks.add(gw)
            if m != "t_gciqr":            # the GC-spread rows carry a placeholder we
                we[gw] = max(we.get(gw, 0), int(f("we")))
            if m == "o_n":
                n[gw] = int(f("num"))
    frm = min(weeks) if weeks else ""
    return {"from": frm, "weeks": sorted(weeks), "we": we, "n": n, "rows": rows}



# ---------------------------------------------------------------------------
# KAE (Key Account Executive) task SLA (owner, 2026-11-11). Same rules as the GC/KAM tabs:
# counted on the task's CREATION day (IST); done = has a completed_at (the status label is
# ignored); on time = completed by created_at + its own sla_in_min; stuck = no completed_at
# and past that time. HIT sellers only. ts_sop_communication is left out: a parked system
# queue (1,047 tasks on 3 KAEs over 30 days, non-HIT, 3 ever completed), not KAE work.
# Overdue callback sub-tasks are left out as on the GC tab.
KAE_BASE = r"""
WITH t AS (
  SELECT t.id, t.seller_id, t.type, t.sub_type, t.status, t.created_at, t.completed_at, t.sla_in_min,
    DATE(t.created_at,'Asia/Kolkata') cd,
    REGEXP_REPLACE(TRIM(CONCAT(COALESCE(u.first_name,''),' ',COALESCE(u.last_name,''))),r'\s+',' ') kae,
    TIMESTAMP_ADD(t.created_at, INTERVAL COALESCE(t.sla_in_min,0) MINUTE) due_ts
  FROM nushop.workboard_tasks t
  JOIN nushop.users u ON u._id = t.assignee AND REPLACE(LOWER(u.role),' ','') IN __KAE_ROLES__
    AND NOT REGEXP_CONTAINS(LOWER(CONCAT(COALESCE(u.first_name,''),' ',COALESCE(u.last_name,''))), r'\bbot\b|dummy|tech team|\btest')
  JOIN nushop.sellers s ON s._id = t.seller_id AND s.seller_account_status='hit' AND s.user_type='seller'
  -- UTC bounds prune the DATE(created_at) partitions; the IST pair defines the window
  WHERE DATE(t.created_at) >= DATE_SUB(CURRENT_DATE(), INTERVAL 91 DAY)
    AND DATE(t.created_at) <= DATE_ADD(CURRENT_DATE(), INTERVAL 1 DAY)
    AND DATE(t.created_at,'Asia/Kolkata') >= DATE_SUB(CURRENT_DATE('Asia/Kolkata'), INTERVAL 90 DAY)
    AND DATE(t.created_at,'Asia/Kolkata') <= CURRENT_DATE('Asia/Kolkata')
    AND t.type != 'ts_sop_communication'
    AND IFNULL(t.sub_type,'') != 'seller_callback_overdue_sub_task'
    AND t.sla_in_min > 0
    -- a GC (card 12101 / GC role) is never a KAE; BigQuery rejects IN-subqueries in a JOIN ON
    AND t.assignee NOT IN __GC_IDS__
),
c AS (
  SELECT *, CASE
    WHEN type='troubleshoot_action' AND sub_type='troubleshoot_manual_action' THEN 'TS manual action'
    WHEN type IN ('meta_automation','campaign_automation','google_task_automation','automation','google_onboarding',
                  'marketing_rto_profit') THEN 'Meta / campaign automation'
    WHEN type IN ('website_automation','catalogue_website','catalogue') THEN 'Website / catalogue'
    WHEN type IN ('facebook_ad_account','business_manager','facebook_page','pixel','access_management',
                  'shopdeck_prepaid','shopdeck_postpaid','postpaid','suspension','personal_facebook_account') THEN 'Ad account / BM'
    WHEN type='crm_generic' THEN 'CRM generic'
    ELSE 'Other' END cat,
    CASE WHEN completed_at IS NOT NULL AND completed_at <= due_ts THEN 'on_time'
         WHEN completed_at IS NOT NULL THEN 'late'
         WHEN CURRENT_TIMESTAMP() > due_ts THEN 'stuck'
         ELSE 'pending' END outcome
  FROM t WHERE kae != ''
)
"""
KAE_SQL = KAE_BASE + r"""
SELECT FORMAT_DATE('%Y-%m-%d', cd) d, cat, kae,
  COUNT(*) created, COUNTIF(outcome='on_time') on_time, COUNTIF(outcome='late') late,
  COUNTIF(outcome='stuck') stuck, COUNTIF(outcome='pending') pending,
  CAST(ROUND(SUM(CASE WHEN outcome='late' THEN TIMESTAMP_DIFF(completed_at, due_ts, MINUTE)
                      WHEN outcome='stuck' THEN TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), due_ts, MINUTE) ELSE 0 END)) AS INT64) over_min
FROM c GROUP BY 1,2,3 ORDER BY 1,2,3
"""
KAE_STUCK_SQL = KAE_BASE + r"""
SELECT c.id task_id, c.kae, c.cat, c.sub_type, c.seller_id,
  COALESCE(NULLIF(TRIM(s.display_name),''), '') sname, IFNULL(c.status,'') status,
  FORMAT_DATE('%Y-%m-%d', c.cd) d, FORMAT_TIMESTAMP('%Y-%m-%d', c.due_ts, 'Asia/Kolkata') due_d,
  CAST(TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), c.due_ts, MINUTE) AS INT64) over_min
FROM c LEFT JOIN nushop.sellers s ON s._id = c.seller_id
WHERE c.outcome='stuck' ORDER BY over_min DESC
"""
KAE_CATS = ["TS manual action", "Meta / campaign automation", "Website / catalogue", "Ad account / BM", "CRM generic", "Other"]


def parse_kae(csv_text, stuck_text):
    """{days, kaes, cats, rows: [dayIdx, catIdx, kaeIdx, created, on_time, late, stuck, pending, overMin],
        stuck: [taskId, kaeIdx, catIdx, subType, sellerId, sellerName, status, day, dueDay, overMin]}"""
    days, kaes, di, ki = [], [], {}, {}

    def idx(v, arr, m):
        if v not in m:
            m[v] = len(arr); arr.append(v)
        return m[v]

    def gi(r, k):
        try:
            return int(float(r.get(k) or 0))
        except ValueError:
            return 0
    rows = []
    for r in csvmod.DictReader(io.StringIO(csv_text)):
        cat = r.get("cat") or "Other"
        rows.append([idx(r["d"], days, di), KAE_CATS.index(cat) if cat in KAE_CATS else 5, idx(r["kae"], kaes, ki),
                     gi(r, "created"), gi(r, "on_time"), gi(r, "late"), gi(r, "stuck"), gi(r, "pending"), gi(r, "over_min")])
    order = sorted(range(len(days)), key=lambda k: days[k]); remap = {o: n for n, o in enumerate(order)}
    for x in rows:
        x[0] = remap[x[0]]
    days = [days[k] for k in order]
    stuck = []
    for r in csvmod.DictReader(io.StringIO(stuck_text or "")):
        cat = r.get("cat") or "Other"
        stuck.append([r.get("task_id") or "", idx(r["kae"], kaes, ki), KAE_CATS.index(cat) if cat in KAE_CATS else 5,
                      (r.get("sub_type") or "")[:60], r.get("seller_id") or "", (r.get("sname") or "")[:60],
                      r.get("status") or "", r.get("d") or "", r.get("due_d") or "", gi(r, "over_min")])
    return {"days": days, "kaes": kaes, "cats": KAE_CATS, "rows": rows, "stuck": stuck}
# ---- Who counts as a GC / GM / KAE (owner, 2026-11-19) -------------------------------------
# GC  = everyone on card 12101 (by user_id OR email: a card user_id can be a stale second account,
#       e.g. Kavita Rai, Shubham Kumar) PLUS any nushop.users account whose role is exactly
#       "admin,growth-consultant". Card wins over role (Aitesam Khan is admin,growth-manager but a
#       1-5K GC on the card; Ravi Dotaniya is a KAE by role but a core GC on the card). Role-only
#       GCs have no card row, so their team / GM / CL read "Unmapped" until the card adds them.
# GM  = role exactly "admin,growth-manager" (google-growth-manager etc. are not GMs here).
# KAE = role exactly "admin,key-account-executive"; google- and revenue- KAEs are excluded, and so
#       is anyone counted as a GC.
# Bot / dummy / test / "Tech Team" accounts never count as GC, KAM or KAE.
_NOT_JUNK = r"NOT REGEXP_CONTAINS(LOWER(CONCAT(COALESCE({a}first_name,''),' ',COALESCE({a}last_name,''))), r'\bbot\b|dummy|tech team|\btest')"
GC_ROLES = "('admin,growth-consultant','growth-consultant,admin')"
GM_ROLES = "('admin,growth-manager','growth-manager,admin')"
KAE_ROLES = "('admin,key-account-executive','key-account-executive,admin')"
# The Team structure sheet is the authoritative roster (owner, 2026-12-14): only these people
# count as current GCs/GMs. Anyone not on it has left -- their sellers were redistributed to a
# current GC or sent to hypercare -- so those sellers follow the CURRENT assignment instead.
# GM always comes from this file, so a GC and their manager can never disagree.
TEAM_STRUCT_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "team_structure.json")
with open(TEAM_STRUCT_FILE) as _f:
    TEAM_STRUCT = json.load(_f)
# Roles that carry a seller book and so appear in the GC rankings and in team_mapping.json.
# KAE / KAM have their own tabs and are not GCs; GM is the manager level.
ROSTER_ROLES = {"Core GC": "Core GC", "GL": "1-5K GL", "Google GC": "Google GC"}
ROSTER_GC = {}
for _p in TEAM_STRUCT["people"]:
    # a person the sheet names but nushop.users has no account for carries id=null; they are
    # listed under "unresolved" in the file and cannot take part in attribution
    if _p["role"] in ROSTER_ROLES and _p.get("id"):
        ROSTER_GC.setdefault(_p["id"], _p)
ROSTER_GM = {p["id"]: p for p in TEAM_STRUCT["people"] if p["role"] == "GM" and p.get("id")}


def _sq(v):
    return "'" + str(v).replace("\\", "\\\\").replace("'", "\\'") + "'"


# GM id -> the spelling the page already uses for that GM (the sheet's), for the current-GM step above
GMROSTER = ("[" + ",".join(
    "STRUCT(%s AS gm_id,%s AS nm)" % (_sq(p["id"]), _sq(p.get("sheet_name") or p["name"]))
    for p in ROSTER_GM.values()) + "]")

ROSTER = ("[" + ",".join(
    "STRUCT(%s AS gc_id,%s AS nm,%s AS gm)" % (_sq(p["id"]), _sq(p["name"]), _sq(p["gm"]))
    for p in ROSTER_GC.values()) + "]")

GC_IDS = f"""(SELECT user_id FROM `blitzscale-prod-project.csv_upload.core_gc_mapping` WHERE user_id IS NOT NULL
     UNION DISTINCT SELECT cu._id FROM nushop.users cu JOIN `blitzscale-prod-project.csv_upload.core_gc_mapping` cm
       ON LOWER(TRIM(cu.email)) = LOWER(TRIM(cm.core_gc_email_id))
     UNION DISTINCT SELECT ru._id FROM nushop.users ru WHERE REPLACE(LOWER(ru.role),' ','') IN {GC_ROLES}
       AND {_NOT_JUNK.format(a='ru.')})"""
for _k, _v in list(globals().items()):
    if isinstance(_v, str) and "__" in _v and _k.isupper():
        globals()[_k] = (_v.replace("__GC_IDS__", GC_IDS).replace("__GM_ROLES__", GM_ROLES)
                           .replace("__KAE_ROLES__", KAE_ROLES).replace("__ROSTER__", ROSTER)
                           .replace("__GMROSTER__", GMROSTER))


# Coverage audit, every refresh: who has HIT tasks in the last 7 days but is either a GC with no
# card 12101 row (shows as "Unmapped") or carries a GC / GM / KAE / KAM-type role yet is counted
# in no tab (e.g. admin,super-admin,growth-consultant). Written to mapping_audit.json and raised
# as a workflow warning so nobody drops out silently.
AUDIT_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "mapping_audit.json")


def audit_sql(today):
    d0 = today - timedelta(days=8)
    return f"""
WITH card AS (
  SELECT user_id uid FROM `blitzscale-prod-project.csv_upload.core_gc_mapping` WHERE user_id IS NOT NULL
  UNION DISTINCT SELECT cu._id FROM nushop.users cu JOIN `blitzscale-prod-project.csv_upload.core_gc_mapping` cm
    ON LOWER(TRIM(cu.email)) = LOWER(TRIM(cm.core_gc_email_id))),
t AS (
  SELECT t.assignee, COUNT(*) tasks, COUNT(DISTINCT t.seller_id) sellers,
    MAX(DATE(t.created_at,'Asia/Kolkata')) last_task
  FROM nushop.workboard_tasks t
  JOIN nushop.sellers s ON s._id=t.seller_id AND s.seller_account_status='hit' AND s.user_type='seller'
  WHERE DATE(t.created_at) BETWEEN DATE '{d0}' AND DATE '{today}'
    AND DATE(t.created_at,'Asia/Kolkata') >= DATE '{today - timedelta(days=7)}'
    AND t.assignee IS NOT NULL
  GROUP BY 1)
SELECT REGEXP_REPLACE(TRIM(CONCAT(COALESCE(u.first_name,''),' ',COALESCE(u.last_name,''))),r'\s+',' ') name,
  u.email, u.role, t.tasks, t.sellers, CAST(t.last_task AS STRING) last_task,
  CASE WHEN t.assignee IN {GC_IDS} THEN 'GC not on card 12101 (team/GM/CL show Unmapped)'
       ELSE 'Not counted in any tab' END issue
FROM t JOIN nushop.users u ON u._id=t.assignee
WHERE t.assignee NOT IN (SELECT uid FROM card)
  AND {_NOT_JUNK.format(a='u.')}
  AND (t.assignee IN {GC_IDS}
       OR ((LOWER(u.role) LIKE '%growth-consultant%' OR LOWER(u.role) LIKE '%growth-manager%'
            OR LOWER(u.role) LIKE '%key-account-executive%' OR LOWER(u.role) LIKE '%key-account-manager%')
           AND REPLACE(LOWER(u.role),' ','') NOT IN {GM_ROLES}
           AND REPLACE(LOWER(u.role),' ','') NOT IN {KAE_ROLES}
           AND LOWER(u.role) NOT LIKE '%google-%' AND LOWER(u.role) NOT LIKE '%revenue-%'
           AND NOT (LOWER(u.role) LIKE '%key-account-manager%' AND {_NOT_JUNK.format(a='u.')})))
ORDER BY issue, tasks DESC"""


def write_audit(session):
    """Optional: never costs the snapshot."""
    try:
        today = datetime.now(timezone(timedelta(hours=5, minutes=30))).date()
        rows = list(csvmod.DictReader(io.StringIO(run_csv(session, audit_sql(today)))))
        for r in rows:
            for k in ("tasks", "sellers"):
                r[k] = int(float(r[k] or 0))
        with open(AUDIT_FILE, "w") as f:
            json.dump({"generatedAt": datetime.now(timezone.utc).isoformat(timespec="seconds"), "window_days": 7,
                       "people": rows}, f, indent=1)
        miss = [r for r in rows if r["issue"].startswith("Not counted")]
        unm = [r for r in rows if not r["issue"].startswith("Not counted")]
        print(f"  mapping audit: {len(unm)} GCs not on card 12101, {len(miss)} task owners counted nowhere")
        if rows:
            names = ", ".join(f"{r['name']} ({r['tasks']})" for r in rows[:25])
            print(f"::warning title=Mapping audit::{len(unm)} GC(s) missing from card 12101, "
                  f"{len(miss)} task owner(s) counted in no tab - see mapping_audit.json: {names}")
    except Exception as e:                                       # noqa: BLE001
        print(f"  ! mapping audit failed ({e})", file=sys.stderr)


def main():
    session = login()
    # CURVE_SQL stays out: its CSV goes to the page verbatim, and it reads ~0 GiB anyway.
    prefetch(session, [DIAG_SQL, GCGM_SQL, GCGMS_SQL, UNASSIGN_SQL, WEEKACT_SQL, STUCK_SQL,
                       PRELIVE_SQL, TASKSLA_SQL, MOVES_SQL, KAE_SQL, KAE_STUCK_SQL, W3DAILY_SQL,
                       SUMMARY_TASKS_SQL, SUMMARY_CALLS_SQL, SUMMARY_PERF_SQL,
                       audit_sql(datetime.now(timezone(timedelta(hours=5, minutes=30))).date())])
    curve_csv = run_csv(session, CURVE_SQL).strip()
    if "Cohort" not in curve_csv.splitlines()[0]:
        print("Unexpected curve header:", curve_csv.splitlines()[0], file=sys.stderr); sys.exit(1)
    diag = parse_diag(run_csv(session, DIAG_SQL))
    if not diag:
        print("Diagnosis query returned no rows", file=sys.stderr); sys.exit(1)
    gcgm = parse_gcgm(run_csv(session, GCGM_SQL))
    gcgms = parse_gcgms(run_csv(session, GCGMS_SQL))
    unas = parse_unassign(run_csv(session, UNASSIGN_SQL))
    weekact = parse_weekact(run_csv(session, WEEKACT_SQL))
    stuck = parse_stuck(run_csv(session, STUCK_SQL))
    prelive = prelive_by_golive(parse_prelive(run_csv(session, PRELIVE_SQL)), gcgms)
    tasksla = parse_tasksla(run_csv(session, TASKSLA_SQL), load_gc_map(session))
    _G = tasksla["roles"].get("GC") or {}
    _team = dict(zip(_G.get("people", []), _G.get("cats", [])))
    stuck["rows"] = [x for x in stuck["rows"] if not (stuck["tasks"][x[1]] in ONLY_15K_TASKS
                                                      and _team.get(stuck["people"][x[2]]) != TEAM_15K)]
    _gc = tasksla["roles"].get("GC", {})
    _left = [n for n in _gc.get("people", []) if _norm_name(n) in EXCLUDE_GCS]
    if _left:
        print(f"  ! EXCLUDE_GCS did not take effect for: {_left}", file=sys.stderr)
    # Optional pieces run LAST: they share the daily BigQuery quota with the required queries
    # above, and a heavy optional query running first could leave TASKSLA_SQL to fail on quota
    # and cost the whole snapshot. A failure here must not cost the snapshot either.
    try:
        moves = parse_moves(run_csv(session, MOVES_SQL))
    except Exception as e:                                       # noqa: BLE001
        print(f"  ! moves query failed ({e}); the moves card will be empty", file=sys.stderr)
        moves = None
    try:
        kae = parse_kae(run_csv(session, KAE_SQL), run_csv(session, KAE_STUCK_SQL))
    except Exception as e:                                       # noqa: BLE001
        print(f"  ! KAE task SLA queries failed ({e}); the KAE tab will say so", file=sys.stderr)
        kae = None
    try:
        w3daily = parse_w3daily(run_csv(session, W3DAILY_SQL))
    except Exception as e:                                       # noqa: BLE001
        print(f"  ! W3 daily query failed ({e}); no projected W3 point", file=sys.stderr)
        w3daily = None
    try:
        summary = parse_summary([run_csv(session, SUMMARY_TASKS_SQL), run_csv(session, SUMMARY_CALLS_SQL),
                                 run_csv(session, SUMMARY_PERF_SQL)])
        if not summary["rows"]:
            summary = None
    except Exception as e:                                       # noqa: BLE001
        print(f"  ! summary queries failed ({e}); keeping the previous summary", file=sys.stderr)
        summary = None
    if summary is None:
        # keep yesterday's rather than blanking the tab; the page shows which date it is from
        try:
            with open(OUT) as f:
                prev_snap = json.load(f)
            prev = prev_snap.get("summary")
            if prev and prev.get("rows"):
                prev["stale_from"] = prev.get("stale_from") or (prev_snap.get("generated_at") or "")[:10]
                summary = prev
        except (FileNotFoundError, json.JSONDecodeError):
            pass

    payload = {"csv": curve_csv, "buckets": BUCKETS, "diagnosis": diag, "offers": OFFERS, "sources": SOURCES, "gcgm": gcgm, "gcgmSellers": gcgms, "unassign": unas, "weekActuals": weekact, "taskSla": tasksla,
               "stuck": stuck,
               "prelive": prelive, "moves": moves, "w3daily": w3daily, "summary": summary, "kae": kae}
    # only rewrite when the DATA changed (ignore the timestamp), to avoid commit noise
    try:
        with open(OUT) as f:
            old = json.load(f)
        if (old.get("csv") == payload["csv"] and old.get("diagnosis") == payload["diagnosis"]
                and old.get("buckets") == payload["buckets"] and old.get("gcgm") == payload["gcgm"]
                and old.get("gcgmSellers") == payload["gcgmSellers"]
                and old.get("unassign") == payload["unassign"]
                and old.get("weekActuals") == payload["weekActuals"]
                and old.get("taskSla") == payload["taskSla"]
                and old.get("stuck") == payload["stuck"]
                and old.get("prelive") == payload["prelive"]
                and old.get("moves") == payload["moves"]
                and old.get("w3daily") == payload["w3daily"]
                and old.get("summary") == payload["summary"]
                and old.get("kae") == payload["kae"]):
            print(f"No data change ({len(diag)} sellers, {len(curve_csv.splitlines())-1} cohorts) - leaving {OUT}."); return
    except (FileNotFoundError, json.JSONDecodeError):
        pass

    out = {"source": "Metabase go-live>1000 base (card 11419 curve) + per-seller diagnosis (cards 11435/11610/12049/12206 + 7753)",
           "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
           **payload}
    with open(OUT, "w") as f:
        json.dump(out, f, separators=(",", ":")); f.write("\n")
    print(f"Wrote {OUT}: {len(curve_csv.splitlines())-1} curve cohorts, {len(diag)} diagnosis sellers, "
          f"{len(gcgm['gc'])+len(gcgm['gm'])} GC/GM rows, {len(gcgms['rows'])} GC/GM sellers, "
          f"{len(unas['rows'])} unassign rows, {len(weekact)} week-actual rows, "
          f"{sum(len(v['rows']) for v in tasksla['roles'].values())} task-SLA rows, "
          f"{len(stuck['rows'])} stuck tasks, "
          f"{len(prelive['rows'])} pre-live day/GC rows, "
          f"{len((summary or {}).get('rows', {}))} summary metrics.")
    write_audit(session)


if __name__ == "__main__":
    try:
        main()
    except urllib.error.HTTPError as e:
        print(f"HTTP {e.code} from Metabase: {e.read().decode('utf-8','replace')[:400]}", file=sys.stderr); sys.exit(1)
    except Exception as e:  # noqa: BLE001
        print(f"Refresh failed: {e}", file=sys.stderr); sys.exit(1)
