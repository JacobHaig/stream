-- Bronze: raw page views, as they land.
CREATE OR REFRESH STREAMING TABLE page_views_raw AS
SELECT * FROM STREAM read_files('mem://landing/page_views/', format => 'json');
