-- Every order in the files under landing/orders/.
CREATE OR REFRESH STREAMING TABLE orders AS
SELECT * FROM STREAM read_files('landing/orders/', format => 'json');
