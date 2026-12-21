# Databricks notebook source
from pyspark.sql import functions as F

spark.sql("CREATE CATALOG IF NOT EXISTS streaming")
for s in ["bronze", "silver", "gold"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS streaming.{s}")

def u(idcol, salt):
    return (F.abs(F.hash(F.col(idcol), F.lit(salt))) % 100000) / 100000.0

N_USERS, N_ARTISTS, N_TRACKS, N_PLAYS = 200_000, 5_000, 50_000, 10_000_000
print("setup done")

# COMMAND ----------

# Cell 2: generate 200,000 users (bronze)
users = (
    spark.range(1, N_USERS + 1).withColumnRenamed("id", "user_id")
    .withColumn("signup_offset", (F.pow(u("user_id", 1), 0.6) * 730).cast("int"))
    .withColumn("signup_date", F.expr("date_add(DATE'2024-01-01', signup_offset)"))
    .withColumn("country",
        F.when(u("user_id", 2) < 0.35, "United States")
         .when(u("user_id", 2) < 0.55, "India")
         .when(u("user_id", 2) < 0.63, "United Kingdom")
         .when(u("user_id", 2) < 0.70, "Brazil")
         .when(u("user_id", 2) < 0.76, "Germany")
         .when(u("user_id", 2) < 0.81, "Canada")
         .when(u("user_id", 2) < 0.86, "Australia")
         .when(u("user_id", 2) < 0.90, "France")
         .when(u("user_id", 2) < 0.94, "Japan")
         .when(u("user_id", 2) < 0.97, "Mexico")
         .otherwise("Spain"))
    .withColumn("age_band",
        F.when(u("user_id", 3) < 0.30, "18-24")
         .when(u("user_id", 3) < 0.65, "25-34")
         .when(u("user_id", 3) < 0.85, "35-44")
         .when(u("user_id", 3) < 0.95, "45-54")
         .otherwise("55+"))
    .withColumn("acquisition_channel",
        F.when(u("user_id", 4) < 0.40, "Organic")
         .when(u("user_id", 4) < 0.65, "Social Ads")
         .when(u("user_id", 4) < 0.80, "Referral")
         .when(u("user_id", 4) < 0.92, "Search Ads")
         .otherwise("Partner"))
    .withColumn("plan_type",
        F.when(u("user_id", 5) < 0.55, "Free")
         .when(u("user_id", 5) < 0.85, "Premium")
         .when(u("user_id", 5) < 0.93, "Student")
         .otherwise("Family"))
    .withColumn("engagement_segment",
        F.when(u("user_id", 6) < 0.20, "Heavy")
         .when(u("user_id", 6) < 0.70, "Regular")
         .otherwise("Light"))
    .withColumn("skip_propensity",
        F.when(F.col("engagement_segment") == "Heavy", 0.08 + 0.10 * u("user_id", 7))
         .when(F.col("engagement_segment") == "Regular", 0.18 + 0.15 * u("user_id", 7))
         .otherwise(0.35 + 0.30 * u("user_id", 7)))
    .withColumn("churn_prob",
        F.when(F.col("plan_type") == "Free", 0.35)
         .when(F.col("plan_type") == "Student", 0.22)
         .when(F.col("plan_type") == "Family", 0.15)
         .otherwise(0.12)
        + F.when(F.col("engagement_segment") == "Light", 0.15)
           .when(F.col("engagement_segment") == "Heavy", -0.08)
           .otherwise(0.0))
    .withColumn("churn_offset", (30 + u("user_id", 8) * 570).cast("int"))
    .withColumn("churn_date_raw", F.expr("date_add(signup_date, churn_offset)"))
    .withColumn("churned",
        (u("user_id", 9) < F.col("churn_prob")) &
        (F.col("churn_date_raw") <= F.lit("2025-12-31").cast("date")))
    .withColumn("churn_date",
        F.when(F.col("churned"), F.col("churn_date_raw")))
    .drop("signup_offset", "churn_prob", "churn_offset", "churn_date_raw")
)

users.write.mode("overwrite").saveAsTable("streaming.bronze.users")
print("users:", users.count())
users.groupBy("plan_type").count().orderBy(F.desc("count")).show()

# COMMAND ----------

# Cell 3: generate 5,000 artists + 50,000 tracks (bronze)
first_words = ["Neon", "Velvet", "Midnight", "Golden", "Electric", "Silent", "Crimson",
               "Lunar", "Solar", "Velvet", "Crystal", "Wild", "Cosmic", "Amber", "Ivory", "Onyx"]
second_words = ["Waves", "Echoes", "Hearts", "Skies", "Rivers", "Lights", "Dreams",
                "Shadows", "Flames", "Tides", "Stars", "Winds", "Souls", "Beats", "Moon", "Sun"]

artists = (
    spark.range(1, N_ARTISTS + 1).withColumnRenamed("id", "artist_id")
    .withColumn("artist_name", F.concat(
        F.element_at(F.array(*[F.lit(w) for w in first_words]),
                     (1 + F.floor(u("artist_id", 11) * 16)).cast("int")),
        F.lit(" "),
        F.element_at(F.array(*[F.lit(w) for w in second_words]),
                     (1 + F.floor(u("artist_id", 12) * 16)).cast("int")),
        F.lit(" "), F.col("artist_id").cast("string")))
    .withColumn("genre",
        F.when(u("artist_id", 13) < 0.25, "Pop")
         .when(u("artist_id", 13) < 0.43, "Hip-Hop")
         .when(u("artist_id", 13) < 0.58, "Rock")
         .when(u("artist_id", 13) < 0.70, "Electronic")
         .when(u("artist_id", 13) < 0.80, "Latin")
         .when(u("artist_id", 13) < 0.88, "R&B")
         .when(u("artist_id", 13) < 0.94, "Country")
         .when(u("artist_id", 13) < 0.97, "Jazz")
         .otherwise("Classical"))
    .withColumn("country",
        F.when(u("artist_id", 14) < 0.40, "United States")
         .when(u("artist_id", 14) < 0.52, "United Kingdom")
         .when(u("artist_id", 14) < 0.62, "India")
         .when(u("artist_id", 14) < 0.70, "Brazil")
         .when(u("artist_id", 14) < 0.78, "South Korea")
         .when(u("artist_id", 14) < 0.85, "Germany")
         .when(u("artist_id", 14) < 0.91, "Canada")
         .when(u("artist_id", 14) < 0.96, "Spain")
         .otherwise("Japan"))
    .withColumn("popularity_tier",
        F.when(F.col("artist_id") <= 50, "Superstar")
         .when(F.col("artist_id") <= 500, "Star")
         .when(F.col("artist_id") <= 2000, "Rising")
         .otherwise("Indie"))
)
artists.write.mode("overwrite").saveAsTable("streaming.bronze.artists")
print("artists:", artists.count())

tracks = (
    spark.range(1, N_TRACKS + 1).withColumnRenamed("id", "track_id")
    .withColumn("artist_id",
        (1 + F.floor(F.pow(u("track_id", 15), 2.2) * N_ARTISTS)).cast("int"))
    .withColumn("track_title", F.concat(
        F.element_at(F.array(*[F.lit(w) for w in second_words]),
                     (1 + F.floor(u("track_id", 16) * 16)).cast("int")),
        F.lit(" of "),
        F.element_at(F.array(*[F.lit(w) for w in first_words]),
                     (1 + F.floor(u("track_id", 17) * 16)).cast("int")),
        F.lit(" "), F.col("track_id").cast("string")))
    .withColumn("duration_sec", (120 + F.pow(u("track_id", 18), 1.5) * 240).cast("int"))
    .withColumn("release_offset", (F.pow(u("track_id", 19), 0.7) * 2190).cast("int"))
    .withColumn("release_date", F.expr("date_add(DATE'2020-01-01', release_offset)"))
    .drop("release_offset")
    .join(artists.select("artist_id", "genre"), "artist_id", "left")
)
tracks.write.mode("overwrite").saveAsTable("streaming.bronze.tracks")
print("tracks:", tracks.count())
tracks.groupBy("genre").count().orderBy(F.desc("count")).show()


# COMMAND ----------

# Cell 4: generate ~10M plays (bronze) with growth, hits, viral spikes, churn-aware dates
users_sel = F.broadcast(users.select(
    "user_id", "signup_date", "churn_date", "skip_propensity",
    "engagement_segment", "plan_type"))
tracks_sel = F.broadcast(tracks.select("track_id", "duration_sec", "genre"))

plays = (
    spark.range(1, 55_000_001).withColumnRenamed("id", "play_id")
    .withColumn("user_id", (1 + F.floor(F.pow(u("play_id", 21), 1.3) * N_USERS)).cast("int"))
    .withColumn("track_raw", (1 + F.floor(F.pow(u("play_id", 22), 3.0) * N_TRACKS)).cast("int"))
    .withColumn("play_offset", (F.pow(u("play_id", 23), 0.75) * 730).cast("int"))
    .withColumn("play_date", F.expr("date_add(DATE'2024-01-01', play_offset)"))
    .withColumn("play_month", F.date_format("play_date", "yyyy-MM"))
    # viral spikes: 3 tracks explode in specific months
    .withColumn("track_id",
        F.when((F.col("play_month") == "2025-06") & (u("play_id", 35) < 0.030), 101)
         .when((F.col("play_month") == "2025-09") & (u("play_id", 35) < 0.025), 202)
         .when((F.col("play_month") == "2024-11") & (u("play_id", 35) < 0.020), 303)
         .otherwise(F.col("track_raw")))
    .withColumn("hour_base",
        F.when(u("play_id", 24) < 0.05, 0)
         .when(u("play_id", 24) < 0.15, 6)
         .when(u("play_id", 24) < 0.35, 12)
         .otherwise(18))
    .withColumn("play_hour", F.col("hour_base") + F.floor(u("play_id", 25) * 6).cast("int"))
    .withColumn("play_min", F.floor(u("play_id", 26) * 60).cast("int"))
    .withColumn("play_sec", F.floor(u("play_id", 27) * 60).cast("int"))
    .withColumn("play_ts", F.expr(
        "make_timestamp(year(play_date), month(play_date), day(play_date), "
        "play_hour, play_min, play_sec)"))
    .withColumn("device",
        F.when(u("play_id", 28) < 0.62, "Mobile")
         .when(u("play_id", 28) < 0.82, "Desktop")
         .when(u("play_id", 28) < 0.92, "Smart Speaker")
         .when(u("play_id", 28) < 0.97, "Tablet")
         .otherwise("Car"))
    .withColumn("platform",
        F.when(u("play_id", 29) < 0.45, "Android")
         .when(u("play_id", 29) < 0.80, "iOS")
         .otherwise("Web"))
    .join(users_sel, "user_id", "left")
    .join(tracks_sel, "track_id", "left")
    .withColumn("seg_keep",
        F.when(F.col("engagement_segment") == "Heavy", 1.0)
         .when(F.col("engagement_segment") == "Regular", 0.55)
         .otherwise(0.25))
    .withColumn("genre_keep",
        F.when(F.col("genre") == "Latin", 0.55 + 0.45 * (F.col("play_offset") / 730.0))
         .when(F.col("genre") == "Rock", 1.0 - 0.45 * (F.col("play_offset") / 730.0))
         .otherwise(0.85))
    .withColumn("weekend_keep",
        F.when(F.dayofweek("play_date").isin(1, 7), 1.0).otherwise(0.88))
    .filter(
        (u("play_id", 30) < F.col("seg_keep")) &
        (F.col("play_date") >= F.col("signup_date")) &
        (F.col("churn_date").isNull() | (F.col("play_date") <= F.col("churn_date"))) &
        (u("play_id", 31) < F.col("genre_keep")) &
        (u("play_id", 32) < F.col("weekend_keep")))
    .withColumn("skipped", u("play_id", 33) < F.col("skip_propensity"))
    .withColumn("seconds_played",
        F.when(F.col("skipped"), (5 + u("play_id", 34) * 25).cast("int"))
         .otherwise(F.least(F.col("duration_sec"),
                     (F.col("duration_sec") * (0.55 + 0.45 * u("play_id", 34))).cast("int"))))
    .withColumn("completed", F.col("seconds_played") >= 0.9 * F.col("duration_sec"))
    .select("play_id", "user_id", "track_id", "play_ts", "play_date", "play_month",
            "seconds_played", "skipped", "completed", "device", "platform")
)

plays.write.mode("overwrite").partitionBy("play_month").saveAsTable("streaming.bronze.plays")
print("plays:", plays.count())
plays.groupBy("play_month").count().orderBy("play_month").show(30)

# COMMAND ----------

# Cell 5: subscription months with MRR (bronze)
subs = (
    users
    .withColumn("start_month", F.expr("date_trunc('month', signup_date)"))
    .withColumn("end_month", F.expr(
        "date_trunc('month', coalesce(churn_date, DATE'2025-12-31'))"))
    .withColumn("month_ts", F.explode(F.expr(
        "sequence(start_month, end_month, interval 1 month)")))
    .withColumn("month", F.col("month_ts").cast("date"))
    .withColumn("mrr",
        F.when(F.col("plan_type") == "Premium",
               F.when(F.col("month") < "2025-01-01", 10.99).otherwise(11.99))
         .when(F.col("plan_type") == "Student", 5.99)
         .when(F.col("plan_type") == "Family", 17.99)
         .otherwise(0.0))
    .select("user_id", "plan_type", "month", "mrr",
            (F.col("month") == F.col("start_month").cast("date")).alias("is_new"),
            (F.col("churn_date").isNotNull() &
             (F.col("month") == F.col("end_month").cast("date"))).alias("is_churn_month"))
)
subs.write.mode("overwrite").saveAsTable("streaming.bronze.subscriptions")
print("subscription rows:", subs.count())
(subs.groupBy(F.date_format("month", "yyyy-MM").alias("month"))
     .agg(F.count("*").alias("subscribers"),
          F.round(F.sum("mrr"), 2).alias("mrr"))
     .orderBy("month").show(30))

# COMMAND ----------

# Cell 6: silver layer — dims, date dimension, facts, quality checks
dim_user = users.select(
    "user_id", "signup_date", "country", "age_band", "acquisition_channel",
    "plan_type", "engagement_segment", "skip_propensity", "churned", "churn_date",
    (F.col("plan_type") != "Free").alias("is_premium"),
    F.date_format("signup_date", "yyyy-MM").alias("signup_month"))
dim_user.write.mode("overwrite").saveAsTable("streaming.silver.dim_user")

dim_artist = artists.select("artist_id", "artist_name", "genre", "country", "popularity_tier")
dim_artist.write.mode("overwrite").saveAsTable("streaming.silver.dim_artist")

dim_track = tracks.join(
    artists.select("artist_id", "artist_name"), "artist_id", "left").select(
    "track_id", "track_title", "artist_id", "artist_name", "genre",
    "duration_sec", "release_date")
dim_track.write.mode("overwrite").saveAsTable("streaming.silver.dim_track")

dim_date = (
    spark.range(731).withColumnRenamed("id", "offset")
    .withColumn("date", F.expr("date_add(DATE'2024-01-01', CAST(offset AS INT))"))
    .select("date",
            F.year("date").alias("year"),
            F.quarter("date").alias("quarter"),
            F.month("date").alias("month"),
            F.date_format("date", "MMM").alias("month_name"),
            F.date_format("date", "yyyy-MM").alias("year_month"),
            F.dayofmonth("date").alias("day"),
            F.date_format("date", "EEEE").alias("day_name"),
            F.dayofweek("date").isin(1, 7).alias("is_weekend"))
)
dim_date.write.mode("overwrite").saveAsTable("streaming.silver.dim_date")

fact_play = plays.dropDuplicates(["play_id"]).dropna(
    subset=["user_id", "track_id", "play_ts"])
fact_play.write.mode("overwrite").partitionBy("play_month").saveAsTable(
    "streaming.silver.fact_play")

fact_subscription = subs.select(
    "user_id", "plan_type", "month", "mrr", "is_new", "is_churn_month")
fact_subscription.write.mode("overwrite").saveAsTable(
    "streaming.silver.fact_subscription")

# quality checks
print("dim_user:", dim_user.count(), "| dim_artist:", dim_artist.count(),
      "| dim_track:", dim_track.count(), "| dim_date:", dim_date.count())
print("fact_play:", fact_play.count(), "| fact_subscription:", fact_subscription.count())
orphans = fact_play.join(dim_user.select("user_id"), "user_id", "left_anti").count()
print("orphan plays (user not in dim_user):", orphans)
print("null devices:", fact_play.filter(F.col("device").isNull()).count())

# COMMAND ----------

# Cell 7: Delta Lake — history, update, time travel, restore
hist = spark.sql("DESCRIBE HISTORY streaming.silver.dim_user")
hist.select("version", "timestamp", "operation").show(truncate=False)
v_before = hist.agg(F.max("version")).first()[0]
print("version before update:", v_before)

def student_count(sql_suffix=""):
    return spark.sql(f"""
        SELECT COUNT(*) c FROM streaming.silver.dim_user {sql_suffix}
        WHERE plan_type = 'Student'""").first()[0]

print("Student users before:", student_count())

# simulate a plan migration: 10% of Students move to Premium
spark.sql("""
    UPDATE streaming.silver.dim_user
    SET plan_type = 'Premium'
    WHERE plan_type = 'Student' AND user_id % 10 = 0
""")
print("Student users after update:", student_count())
print("Student users in old version (time travel):",
      student_count(f"VERSION AS OF {v_before}"))

# undo the change completely
spark.sql(f"RESTORE TABLE streaming.silver.dim_user TO VERSION AS OF {v_before}")
print("Student users after restore:", student_count())

# COMMAND ----------

# Cell 8: MERGE late-arriving plays (idempotent) + OPTIMIZE/ZORDER
late = (
    spark.range(100_000_001, 100_010_001).withColumnRenamed("id", "play_id")
    .withColumn("user_id", (1 + F.floor(u("play_id", 41) * N_USERS)).cast("int"))
    .withColumn("track_id", (1 + F.floor(F.pow(u("play_id", 42), 3.0) * N_TRACKS)).cast("int"))
    .withColumn("offset", (u("play_id", 43) * 30).cast("int"))
    .withColumn("play_date", F.expr("date_add(DATE'2025-12-01', offset)"))
    .withColumn("play_ts", F.expr(
        "make_timestamp(year(play_date), month(play_date), day(play_date), 20, 15, 0)"))
    .withColumn("play_month", F.lit("2025-12"))
    .withColumn("seconds_played", F.lit(180))
    .withColumn("skipped", F.lit(False))
    .withColumn("completed", F.lit(True))
    .withColumn("device", F.lit("Mobile"))
    .withColumn("platform", F.lit("Android"))
    .select("play_id", "user_id", "track_id", "play_ts", "play_date", "play_month",
            "seconds_played", "skipped", "completed", "device", "platform")
)
late.createOrReplaceTempView("late_plays")

merge_sql = """
MERGE INTO streaming.silver.fact_play t
USING late_plays s ON t.play_id = s.play_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
"""
spark.sql(merge_sql)
print("fact_play after merge:",
      spark.table("streaming.silver.fact_play").count())

# run it again: idempotent, count must not change
spark.sql(merge_sql)
print("fact_play after re-merge (must be same):",
      spark.table("streaming.silver.fact_play").count())

# compact small files + co-locate by user/track for fast filtering
spark.sql("OPTIMIZE streaming.silver.fact_play ZORDER BY (user_id, track_id)").show(truncate=False)


# COMMAND ----------

# Cell 9: gold marts part 1 — daily KPIs, track/artist performance, genre trend
spark.sql("""
CREATE OR REPLACE TABLE streaming.gold.gold_daily_kpis AS
SELECT
    play_date AS date,
    COUNT(*) AS plays,
    COUNT(DISTINCT user_id) AS unique_listeners,
    ROUND(AVG(CASE WHEN skipped THEN 1.0 ELSE 0.0 END), 4) AS skip_rate,
    ROUND(AVG(CASE WHEN completed THEN 1.0 ELSE 0.0 END), 4) AS completion_rate,
    ROUND(SUM(seconds_played) / 3600.0, 1) AS listening_hours
FROM streaming.silver.fact_play
GROUP BY play_date
""")

spark.sql("""
CREATE OR REPLACE TABLE streaming.gold.gold_track_performance AS
SELECT
    t.track_id, t.track_title, t.artist_name, t.genre,
    COUNT(*) AS plays,
    COUNT(DISTINCT p.user_id) AS unique_listeners,
    ROUND(AVG(CASE WHEN p.skipped THEN 1.0 ELSE 0.0 END), 4) AS skip_rate,
    ROUND(AVG(CASE WHEN p.completed THEN 1.0 ELSE 0.0 END), 4) AS completion_rate,
    ROUND(SUM(p.seconds_played) / 3600.0, 1) AS listening_hours,
    ROW_NUMBER() OVER (ORDER BY COUNT(*) DESC) AS play_rank
FROM streaming.silver.fact_play p
JOIN streaming.silver.dim_track t ON p.track_id = t.track_id
GROUP BY t.track_id, t.track_title, t.artist_name, t.genre
""")

spark.sql("""
CREATE OR REPLACE TABLE streaming.gold.gold_artist_performance AS
SELECT
    a.artist_id, a.artist_name, a.genre, a.popularity_tier,
    COUNT(*) AS plays,
    COUNT(DISTINCT p.user_id) AS unique_listeners,
    COUNT(DISTINCT p.track_id) AS tracks_played,
    ROUND(AVG(CASE WHEN p.skipped THEN 1.0 ELSE 0.0 END), 4) AS skip_rate,
    ROW_NUMBER() OVER (ORDER BY COUNT(*) DESC) AS play_rank
FROM streaming.silver.fact_play p
JOIN streaming.silver.dim_track t ON p.track_id = t.track_id
JOIN streaming.silver.dim_artist a ON t.artist_id = a.artist_id
GROUP BY a.artist_id, a.artist_name, a.genre, a.popularity_tier
""")

spark.sql("""
CREATE OR REPLACE TABLE streaming.gold.gold_genre_trend AS
SELECT
    p.play_month, t.genre,
    COUNT(*) AS plays,
    ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY p.play_month), 2) AS share_pct
FROM streaming.silver.fact_play p
JOIN streaming.silver.dim_track t ON p.track_id = t.track_id
GROUP BY p.play_month, t.genre
""")

print("gold_daily_kpis:", spark.table("streaming.gold.gold_daily_kpis").count())
print("gold_track_performance:", spark.table("streaming.gold.gold_track_performance").count())
spark.sql("""
    SELECT play_rank, track_id, track_title, artist_name, genre, plays, skip_rate
    FROM streaming.gold.gold_track_performance
    ORDER BY play_rank LIMIT 5
""").show(truncate=False)
spark.sql("""
    SELECT play_month, genre, share_pct
    FROM streaming.gold.gold_genre_trend
    WHERE genre IN ('Latin', 'Rock') AND play_month IN ('2024-06', '2025-12')
    ORDER BY genre, play_month
""").show()

# COMMAND ----------

# Cell 10: gold marts part 2 — cohort retention, MRR, heatmap, viral check
spark.sql("""
CREATE OR REPLACE TABLE streaming.gold.gold_user_cohort AS
WITH cohort AS (
    SELECT user_id, signup_month FROM streaming.silver.dim_user
),
activity AS (
    SELECT DISTINCT user_id, play_month FROM streaming.silver.fact_play
),
joined AS (
    SELECT
        c.signup_month,
        CAST(months_between(
            to_date(concat(a.play_month, '-01')),
            to_date(concat(c.signup_month, '-01'))) AS INT) AS months_since_signup,
        c.user_id
    FROM cohort c
    JOIN activity a ON c.user_id = a.user_id
),
sizes AS (
    SELECT signup_month, COUNT(*) AS cohort_users
    FROM cohort GROUP BY signup_month
)
SELECT
    j.signup_month, j.months_since_signup, s.cohort_users,
    COUNT(DISTINCT j.user_id) AS active_users,
    ROUND(100.0 * COUNT(DISTINCT j.user_id) / s.cohort_users, 2) AS retention_pct
FROM joined j
JOIN sizes s ON j.signup_month = s.signup_month
GROUP BY j.signup_month, j.months_since_signup, s.cohort_users
""")

spark.sql("""
CREATE OR REPLACE TABLE streaming.gold.gold_subscription_mrr AS
SELECT
    month, plan_type,
    COUNT(*) AS subscribers,
    ROUND(SUM(mrr), 2) AS mrr,
    ROUND(SUM(mrr) / COUNT(*), 2) AS arpu,
    SUM(CASE WHEN is_new THEN 1 ELSE 0 END) AS new_subscribers,
    SUM(CASE WHEN is_churn_month THEN 1 ELSE 0 END) AS churned_subscribers,
    ROUND(100.0 * SUM(CASE WHEN is_churn_month THEN 1 ELSE 0 END) / COUNT(*), 2) AS churn_rate_pct
FROM streaming.silver.fact_subscription
GROUP BY month, plan_type
""")

spark.sql("""
CREATE OR REPLACE TABLE streaming.gold.gold_hourly_heatmap AS
SELECT
    dayofweek(play_date) AS day_of_week,
    date_format(play_date, 'EEEE') AS day_name,
    hour(play_ts) AS hour,
    COUNT(*) AS plays
FROM streaming.silver.fact_play
GROUP BY dayofweek(play_date), date_format(play_date, 'EEEE'), hour(play_ts)
""")

print("gold_user_cohort:", spark.table("streaming.gold.gold_user_cohort").count())
print("gold_subscription_mrr:", spark.table("streaming.gold.gold_subscription_mrr").count())
print("gold_hourly_heatmap:", spark.table("streaming.gold.gold_hourly_heatmap").count())

# viral spike check: tracks 101 / 202 / 303 in their viral months vs neighbours
spark.sql("""
    SELECT track_id, play_month, COUNT(*) AS plays
    FROM streaming.silver.fact_play
    WHERE (track_id = 101 AND play_month IN ('2025-05','2025-06','2025-07'))
       OR (track_id = 202 AND play_month IN ('2025-08','2025-09','2025-10'))
       OR (track_id = 303 AND play_month IN ('2024-10','2024-11','2024-12'))
    GROUP BY track_id, play_month
    ORDER BY track_id, play_month
""").show()

# cohort sanity: one mid-size cohort, retention decay
spark.sql("""
    SELECT signup_month, months_since_signup, cohort_users, active_users, retention_pct
    FROM streaming.gold.gold_user_cohort
    WHERE signup_month = '2025-01' AND months_since_signup <= 6
    ORDER BY months_since_signup
""").show()

# COMMAND ----------

# Cell 11: export gold + dims to CSV in a Volume (Power BI import + safety net)
spark.sql("CREATE VOLUME IF NOT EXISTS streaming.gold.exports")

export_tables = [
    "gold.gold_daily_kpis", "gold.gold_track_performance",
    "gold.gold_artist_performance", "gold.gold_genre_trend",
    "gold.gold_user_cohort", "gold.gold_subscription_mrr",
    "gold.gold_hourly_heatmap",
    "silver.dim_user", "silver.dim_artist", "silver.dim_track", "silver.dim_date",
]
for t in export_tables:
    name = t.split(".")[1]
    (spark.table(f"streaming.{t}").coalesce(1).write.mode("overwrite")
        .option("header", True)
        .csv(f"/Volumes/streaming/gold/exports/{name}"))
    print("exported", name)
print("all exports done")

# COMMAND ----------

