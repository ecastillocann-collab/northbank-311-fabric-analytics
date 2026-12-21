-- Run in the SQL analytics endpoint of Northbank311. Read-only.
-- Aged counts include requests still open exactly 30 days after receipt.
WITH teams AS (
 SELECT district,service,
  SUM(CASE WHEN vintage='B' THEN aged ELSE 0 END) AS original_aged,
  SUM(CASE WHEN vintage='C' THEN aged ELSE 0 END) AS revised_aged,
  SUM(CASE WHEN vintage='C' AND priority='P1' THEN aged ELSE 0 END) AS urgent_aged,
  SUM(CASE WHEN vintage='C' THEN open_count ELSE 0 END) AS revised_open
 FROM dbo.nb311_gold
 WHERE month_end='2026-03-31' AND vintage IN ('B','C')
 GROUP BY district,service
), shares AS (
 SELECT district,service,100.0*revised_aged/NULLIF(revised_open,0) AS aged_pct,
 ROW_NUMBER() OVER (ORDER BY 1.0*revised_aged/NULLIF(revised_open,0) DESC,urgent_aged DESC,district,service) AS share_rank
 FROM teams WHERE revised_open>=100
)
SELECT t.district,t.service,original_aged,revised_aged,revised_aged-original_aged AS net_change,
 ROW_NUMBER() OVER (ORDER BY revised_aged DESC,urgent_aged DESC,t.district,t.service) AS volume_rank,
 urgent_aged,revised_open,ROUND(aged_pct,2) AS aged_pct,share_rank
FROM teams t LEFT JOIN shares s ON s.district=t.district AND s.service=t.service
ORDER BY volume_rank;

-- Expect 0 exceptions for 60 reporting periods across 3 releases and 8 districts.
WITH m AS (
 SELECT vintage,district,month_end,SUM(intake) AS received,SUM(closures) AS finished,SUM(open_count) AS closing
 FROM dbo.nb311_gold GROUP BY vintage,district,month_end
), prior AS (
 SELECT *,LAG(closing,1,0) OVER(PARTITION BY vintage,district ORDER BY month_end) AS opening FROM m
)
SELECT * FROM prior WHERE opening+received-finished<>closing;

-- Original and restated city totals. February should be identical across releases.
SELECT month_end,vintage,SUM(intake) AS received,SUM(closures) AS finished,
 SUM(open_count) AS outstanding,SUM(aged) AS aged_30,
 SUM(CASE WHEN priority='P1' THEN aged ELSE 0 END) AS urgent_aged
FROM dbo.nb311_gold WHERE month_end IN ('2026-02-28','2026-03-31') AND vintage IN ('B','C')
GROUP BY month_end,vintage ORDER BY month_end,vintage;

-- Expect no duplicate keys.
SELECT vintage,month_end,district,service,priority,COUNT(*) AS copies
FROM dbo.nb311_gold GROUP BY vintage,month_end,district,service,priority HAVING COUNT(*)<>1;

-- March 1 was 30 days before month-end. A month-end closure is not open at day's end.
WITH cases AS (
 SELECT 1 AS id, CAST('20260301' AS date) AS opened, CAST(NULL AS date) AS closed,1 AS expected_open,1 AS expected_aged
 UNION ALL SELECT 2,'20260331','20260331',0,0
 UNION ALL SELECT 3,'20260302',NULL,1,0
 UNION ALL SELECT 4,'20260301','20260401',1,1
 UNION ALL SELECT 5,'20260301','20260331',0,0
), evaluated AS (
 SELECT *,CASE WHEN opened<='20260331' AND (closed IS NULL OR closed>'20260331') THEN 1 ELSE 0 END AS actual_open
 FROM cases
)
SELECT * FROM evaluated WHERE expected_open<>actual_open OR
 expected_aged<>CASE WHEN actual_open=1 AND DATEDIFF(day,opened,'20260331')>=30 THEN 1 ELSE 0 END;
