-- Users: apply the change files to one row per user (AUTO CDC, SCD type 1).
-- The key is id; seq says which change is newer; a row with op = 'delete'
-- deletes the user. The op and seq columns are not stored.
CREATE OR REFRESH STREAMING TABLE users;

CREATE FLOW users_cdc AS AUTO CDC INTO users
FROM STREAM read_files('landing/users/', format => 'csv')
KEYS (id)
APPLY AS DELETE WHEN op = 'delete'
SEQUENCE BY seq
COLUMNS * EXCEPT (op, seq)
STORED AS SCD TYPE 1;
