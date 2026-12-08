-- Bronze: raw page views, as they land. Paths are relative to the folder
-- given to `stream run`.
CREATE OR REFRESH STREAMING TABLE page_views_raw AS
SELECT * FROM STREAM read_files('landing/page_views/', format => 'json');
