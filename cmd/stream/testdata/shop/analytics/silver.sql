-- Silver: the columns we use, and only rows with a user. page_views_raw is
-- a table of the ingest pipeline.
CREATE OR REFRESH STREAMING TABLE page_views (
  CONSTRAINT has_user EXPECT (user_id IS NOT NULL) ON VIOLATION DROP ROW
) AS
SELECT user_id, page, day FROM STREAM(page_views_raw);
