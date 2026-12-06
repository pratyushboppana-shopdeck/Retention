"""One-off, read-only: W46 sellers' W3 spend (30 Nov - 6 Dec 2026) including today's live spend.
Same daily source as the dashboard's GC & GM queries: marketing_spends (net of GST) through D-2,
live Google / Meta insights from D-1, today's partial day included. Delete after use."""
import json, os, sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))
import refresh as R
ids = json.load(open(os.path.join(os.path.dirname(__file__), "w46.json")))
inl = ",".join("'%s'" % i for i in ids if all(c in "0123456789abcdef" for c in i))
sql = r"""
WITH ts AS (
  SELECT seller_id, DATE(date) d, spend/1.18 sp, 'ms' src FROM `nushop.marketing_spends`
    WHERE DATE(date) BETWEEN DATE '2026-11-30' AND DATE_SUB(CURRENT_DATE(), INTERVAL 2 DAY) AND marketing_channel != 'whatsapp'
  UNION ALL SELECT seller_id, spend_date, spend, 'g' FROM `nushop.google_marketing_insights_master`
    WHERE breakdown_key IS NULL AND spend_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY) AND spend_date <= DATE '2026-12-06'
  UNION ALL SELECT seller_id, DATE(spend_date, "Asia/Kolkata"), spend, 'fb' FROM `fb_marketings.fb_marketing_insights`
    WHERE breakdown_key IS NULL AND DATE(spend_date) >= DATE_SUB(CURRENT_DATE(), INTERVAL 2 DAY)
      AND DATE(spend_date, "Asia/Kolkata") >= DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY) AND DATE(spend_date, "Asia/Kolkata") <= DATE '2026-12-06'
)
SELECT seller_id, ROUND(SUM(sp)) w3, ROUND(SUM(IF(d = DATE '2026-12-06', sp, 0))) today, ROUND(SUM(IF(d = DATE '2026-12-05', sp, 0))) sat,
  FORMAT_DATE('%%Y-%%m-%%d', MAX(d)) last_day, CURRENT_DATE('Asia/Kolkata') ist_today
FROM ts WHERE seller_id IN (%s) AND d BETWEEN DATE '2026-11-30' AND DATE '2026-12-06'
GROUP BY seller_id ORDER BY w3 DESC
""" % inl
s = R.login()
print(R.run_csv(s, sql))
print(R.run_csv(s, "SELECT CURRENT_DATE('Asia/Kolkata') ist_today, CURRENT_TIMESTAMP() now_utc"))
