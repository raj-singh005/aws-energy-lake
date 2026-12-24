SELECT day, count(*) AS slots, count(actual) AS observed,
       count(*) - count(actual) AS pending,
       round(avg(actual), 2) AS avg_intensity,
       round(avg(abs_error), 2) AS mae
FROM grid_readings
WHERE day BETWEEN '{first}' AND '{last}'
GROUP BY day
ORDER BY day
