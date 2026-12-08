CREATE OR REFRESH STREAMING TABLE page_views_raw AS
SELECT * FROM STREAM read_files('landing/page_views/', format => 'json');

CREATE OR REFRESH STREAMING TABLE home_views AS
SELECT user_id, page FROM STREAM(page_views_raw)
WHERE pge = '/home';
