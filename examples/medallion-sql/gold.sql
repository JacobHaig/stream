-- Gold: the number of views of each day.
CREATE OR REFRESH MATERIALIZED VIEW views_per_day AS
SELECT day, count(*) AS views
FROM page_views
GROUP BY day;

-- Gold: the number of views of each country. A view whose user does not
-- exist (or was deleted) has no match, so it is not counted.
CREATE OR REFRESH MATERIALIZED VIEW views_per_country AS
SELECT country, count(*) AS views
FROM page_views JOIN users ON user_id = id
GROUP BY country;
