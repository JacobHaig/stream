-- Bronze: every page view, as it arrived.
-- The schema comes from the data. With addNewColumns, a new field in the
-- files becomes a new column.
CREATE OR REFRESH STREAMING TABLE page_views_raw AS
SELECT * FROM STREAM read_files('landing/page_views/', format => 'json',
  schemaEvolutionMode => 'addNewColumns');
