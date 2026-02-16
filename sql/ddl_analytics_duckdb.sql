CREATE SCHEMA IF NOT EXISTS analytics;

CREATE TABLE IF NOT EXISTS analytics.dim_date (
  date_key INTEGER PRIMARY KEY,
  date DATE,
  year INTEGER,
  month INTEGER,
  day INTEGER,
  week INTEGER
);

CREATE TABLE IF NOT EXISTS analytics.dim_channel (
  channel_id VARCHAR PRIMARY KEY,
  title VARCHAR,
  country VARCHAR,
  published_at TIMESTAMP
);

CREATE TABLE IF NOT EXISTS analytics.dim_video (
  video_id VARCHAR PRIMARY KEY,
  channel_id VARCHAR,
  title VARCHAR,
  published_at TIMESTAMP,
  category_id VARCHAR,
  duration_iso VARCHAR,
  duration_seconds INTEGER,
  is_short BOOLEAN,
  privacy_status VARCHAR
);

CREATE TABLE IF NOT EXISTS analytics.fact_video_daily (
  snapshot_date DATE,
  video_id VARCHAR,
  channel_id VARCHAR,
  views BIGINT,
  likes BIGINT,
  comments BIGINT,
  views_delta BIGINT,
  likes_delta BIGINT,
  comments_delta BIGINT,
  PRIMARY KEY (snapshot_date, video_id)
);

CREATE TABLE IF NOT EXISTS analytics.fact_channel_daily (
  snapshot_date DATE,
  channel_id VARCHAR,
  subscriber_count BIGINT,
  subscriber_delta BIGINT,
  view_count BIGINT,
  view_delta BIGINT,
  video_count BIGINT,
  video_count_delta BIGINT,
  PRIMARY KEY (snapshot_date, channel_id)
);
