# WavePlay — Music Streaming Analytics

Synthetic music-streaming project built in Databricks (bronze/silver/gold) and reported in Power BI.
Data is generated, Jan 2024-Dec 2025, 9.36M plays. Patterns are designed, not real users.

## Headline numbers
- Total plays: 9.36M
- Avg daily unique listeners: 10.32K
- Total listening hours: 333.4K
- Skip rate: 24.0%
- Completion rate: 16.6%
- Latest MRR (Dec 2025): $1.00M
- Latest subscribers: 178.27K
- Latest ARPU: $5.63
- Latest churn: 1.5%

## Findings
1. Growth: plays and MRR rise steadily through 2024-2025; MRR reaches about $1.00M by Dec 2025, Premium is the largest plan.
2. Viral track: "Lights of Silent 1" (Pop) has about 262K plays, far above the next tracks.
3. Genre shift: Latin share rises over time while Rock share falls; Pop stays on top.
4. Listening time: peak listening is evening, 18:00-23:00, every day of the week.
5. Retention: cohort retention starts around 45-50% in month 1 and settles in the mid-30s to low-40s percent.
6. Quality: skip rate stays near 24% and completion near 16.6%, so growth is volume-led, not engagement-led.

## Report pages
Executive Overview, Content, Users & Churn, Listening Patterns, Track Drillthrough, Info/Help.
Left page navigator, year slicer, Top 10 tracks/artists, genre trend, MRR by plan,
cohort retention matrix with conditional formatting, hourly listening heatmap.

## Stack
Databricks / Spark SQL for generation and gold tables, CSV export, Power BI Desktop,
14 DAX measures, star-schema relationships (3), drillthrough and page navigation.
Power BI also connected directly to Databricks SQL Warehouse (Serverless Starter) on Dec 21, 2026; imported streaming.gold.gold_daily_kpis and verified SUM(plays)=9,364,236, matching CSV report.

## Databricks notebook
[databricks/waveplay-generation.py](databricks/waveplay-generation.py)

## Screenshots
![Executive](screenshots/executive.png)
![Content](screenshots/content.png)
![Users & Churn](screenshots/users-churn.png)
![Listening Patterns](screenshots/listening-patterns.png)
![Track Drillthrough](screenshots/track-drillthrough.png)

Full report: [WavePlay_Report.pdf](WavePlay_Report.pdf)
