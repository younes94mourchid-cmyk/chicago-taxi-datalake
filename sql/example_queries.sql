-- Example queries on the gold serving layer (PostgreSQL, schema "gold").
-- make psql   (or any SQL client: localhost:5432 / warehouse, user bi_reader / bi_reader)

-- 1. Revenue per day
SELECT trip_date, day_of_week, trips, total_revenue, avg_revenue_per_trip
FROM gold.daily_kpis
ORDER BY trip_date;

-- 2. Average / median trip duration per month
SELECT trip_month,
       SUM(trips)                                             AS trips,
       ROUND((SUM(avg_trip_minutes * trips) / SUM(trips))::numeric, 2)   AS avg_trip_minutes,
       ROUND(AVG(median_trip_minutes)::numeric, 2)                   AS avg_daily_median_minutes
FROM gold.daily_kpis
GROUP BY trip_month
ORDER BY trip_month;

-- 3. Top 10 pickup zones per month
SELECT trip_month, rank, community_area_name, side, trips, share_of_trips_pct, total_revenue
FROM gold.pickup_area_ranking
WHERE rank <= 10
ORDER BY trip_month, rank;

-- 4. Busiest hours (Mon=1 .. Sun=7)
SELECT pickup_day_of_week, pickup_hour, avg_trips_per_day, avg_trip_minutes
FROM gold.hourly_demand
ORDER BY avg_trips_per_day DESC
LIMIT 10;

-- 5. Most frequent routes
SELECT rank, pickup_area_name, dropoff_area_name, trips, avg_trip_minutes, avg_revenue_per_trip
FROM gold.top_routes
ORDER BY rank
LIMIT 20;

-- 6. Payment mix and tipping behaviour
SELECT trip_month, payment_type, trips, share_of_trips_pct, share_of_revenue_pct, avg_tip_pct
FROM gold.payment_mix
ORDER BY trip_month, trips DESC;

-- 7. Company leaderboard
SELECT company, SUM(trips) AS trips, SUM(total_revenue) AS revenue, MAX(active_taxis) AS max_active_taxis
FROM gold.company_performance
GROUP BY company
ORDER BY revenue DESC
LIMIT 15;
