CREATE TABLE IF NOT EXISTS analytics.fact_channel_daily (
  snapshot_date DATE,
  channel_id VARCHAR,
  subscribers BIGINT,
  views BIGINT,
  total_videos BIGINT,
  subscribers_delta BIGINT,
  views_delta BIGINT,
  videos_delta BIGINT,
  PRIMARY KEY (snapshot_date, channel_id)
);

DELETE FROM analytics.fact_channel_daily;

INSERT INTO analytics.fact_channel_daily (
  snapshot_date,
  channel_id,
  subscribers,
  views,
  total_videos,
  subscribers_delta,
  views_delta,
  videos_delta
)
WITH dedup AS (
  SELECT
    snapshot_date,
    channel_id,
    subscriber_count,
    view_count,
    video_count,
    ROW_NUMBER() OVER (
      PARTITION BY snapshot_date, channel_id
      ORDER BY snapshot_ts DESC, channel_id
    ) AS rn
  FROM raw.channel_snapshot
  WHERE snapshot_date IS NOT NULL
    AND channel_id IS NOT NULL
),
base AS (
  SELECT
    snapshot_date,
    channel_id,
    TRY_CAST(subscriber_count AS BIGINT) AS subscribers,
    TRY_CAST(view_count AS BIGINT) AS views,
    TRY_CAST(video_count AS BIGINT) AS total_videos
  FROM dedup
  WHERE rn = 1
),
final AS (
  SELECT
    snapshot_date,
    channel_id,
    subscribers,
    views,
    total_videos,
    COALESCE(
      subscribers - LAG(subscribers) OVER (
        PARTITION BY channel_id
        ORDER BY snapshot_date
      ),
      0
    ) AS subscribers_delta,
    COALESCE(
      views - LAG(views) OVER (
        PARTITION BY channel_id
        ORDER BY snapshot_date
      ),
      0
    ) AS views_delta,
    COALESCE(
      total_videos - LAG(total_videos) OVER (
        PARTITION BY channel_id
        ORDER BY snapshot_date
      ),
      0
    ) AS videos_delta
  FROM base
)
SELECT
  snapshot_date,
  channel_id,
  subscribers,
  views,
  total_videos,
  subscribers_delta,
  views_delta,
  videos_delta
FROM final
ORDER BY snapshot_date, channel_id;
