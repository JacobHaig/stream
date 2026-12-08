-- Gold: views per day, and views per country.
CREATE OR REFRESH MATERIALIZED VIEW views_per_day AS
SELECT day, count(*) AS views FROM page_views GROUP BY day;

CREATE OR REFRESH MATERIALIZED VIEW views_per_country AS
SELECT country, count(*) AS views
FROM page_views JOIN users ON user_id = id
GROUP BY country;
