-- Silver, all columns: * follows the columns of bronze, so a new column in
-- bronze appears here too. A page view must have a user.
-- Edited on day 3: leave out the "/health" page.
CREATE OR REFRESH STREAMING TABLE page_views (
  CONSTRAINT has_user EXPECT (user_id IS NOT NULL) ON VIOLATION DROP ROW
) AS
SELECT * FROM STREAM(page_views_raw)
WHERE page <> '/health';

-- Silver, named columns: a new column in bronze does not appear here.
CREATE OR REFRESH STREAMING TABLE page_views_slim (
  CONSTRAINT has_user EXPECT (user_id IS NOT NULL) ON VIOLATION DROP ROW
) AS
SELECT user_id, page, day FROM STREAM(page_views_raw);
