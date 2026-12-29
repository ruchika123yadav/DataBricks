-- Run after selecting the catalog and retail_demo schema.
SELECT * FROM gold_monthly_sales ORDER BY month, category, state;
SELECT category, SUM(sales) AS sales, SUM(units) AS units
FROM gold_monthly_sales GROUP BY category ORDER BY sales DESC;
SELECT COUNT(*) AS rejected_orders FROM quarantine_orders;

