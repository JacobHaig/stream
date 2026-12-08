CREATE OR REFRESH STREAMING TABLE page_views_raw AS
SELEC * FROM STREAM read_files('landing/page_views/', format => 'json');
