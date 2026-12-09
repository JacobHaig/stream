-- Bronze: the input files, as they arrived. The schemas come from the data.

-- Every order, from the JSON files under landing/orders/.
CREATE OR REFRESH STREAMING TABLE orders_raw AS
SELECT * FROM STREAM read_files('landing/orders/', format => 'json');

-- Every customer change, from the CSV files under landing/customers/.
CREATE OR REFRESH STREAMING TABLE customer_changes AS
SELECT * FROM STREAM read_files('landing/customers/', format => 'csv');
