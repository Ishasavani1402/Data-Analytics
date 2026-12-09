create database marketplace_margin_leakage;
use marketplace_margin_leakage;

with revenue as (select p.brand , sum((p.mrp * o.quantity)) as gmv ,
round(avg(o.discount_pct),2) as avg_discount , 
SUM((p.mrp * o.quantity) * (o.discount_pct / 100)) AS total_discount ,
SUM(p.mrp * o.quantity * (1 - o.discount_pct / 100) * s.commission_pct / 100) AS total_commission,
 SUM(COALESCE(o.customer_shipping_fee, 0)) AS total_shipping_fee
from orders_clean o
join products_clean p on p.product_id = o.product_id 
join sellers_clean s on s.seller_id = p.seller_id
where o.order_status = "Delivered" 
group by p.brand)
select brand , gmv ,  avg_discount , 
(gmv - total_discount) as net_revenue , 
Round(total_commission + total_shipping_fee, 2) AS platform_revenue 
from revenue ;

with revenue as (select p.category , sum((p.mrp * o.quantity)) as gmv ,
round(avg(o.discount_pct),2) as avg_discount , 
SUM((p.mrp * o.quantity) * (o.discount_pct / 100)) AS total_discount ,
SUM(p.mrp * o.quantity * (1 - o.discount_pct / 100) * s.commission_pct / 100) AS total_commission,
SUM(COALESCE(o.customer_shipping_fee, 0)) AS total_shipping_fee
from orders_clean o
join products_clean p on p.product_id = o.product_id 
join sellers_clean s on s.seller_id = p.seller_id
where o.order_status = "Delivered" 
group by p.category)
select category , gmv ,  avg_discount , 
(gmv - total_discount) as net_revenue , 
Round(total_commission + total_shipping_fee, 2) AS platform_revenue ,
ROUND((total_commission + total_shipping_fee) / (gmv - total_discount) * 100, 2) AS take_rate_pct
from revenue ;

select p.brand  , ROUND(SUM(p.mrp * o.quantity * (1 - o.discount_pct / 100) * s.commission_pct / 100
+ o.customer_shipping_fee), 2) AS platform_revenue
from products_clean p left join orders_clean o on p.product_id = o.product_id left join 
sellers_clean s on p.seller_id = s.seller_id where o.order_status = "Delivered"
group by p.brand order by platform_revenue desc;

select p.category , round(avg(s.commission_pct),2) avg_commision 
from products_clean p inner join sellers_clean s on p.seller_id = s.seller_id
group by category order by avg_commision desc;

with a as (select month(o.order_date) as order_month , 
monthname(o.order_date) as month_name , 
sum((p.mrp * o.quantity)) as gmv ,
round(avg(o.discount_pct),2) as avg_discount , 
SUM((p.mrp * o.quantity) * (o.discount_pct / 100)) AS total_discount ,
SUM(p.mrp * o.quantity * (1 - o.discount_pct / 100) * s.commission_pct / 100) AS total_commission,
SUM(COALESCE(o.customer_shipping_fee, 0)) AS total_shipping_fee 
from orders_clean o
join products_clean p on p.product_id = o.product_id 
join sellers_clean s on s.seller_id = p.seller_id
where o.order_status = "Delivered" 
group by order_month , month_name , date_format(o.order_date, '%Y-%m'))
select order_month ,month_name ,  (gmv - total_discount) as net_revenue , 
Round(total_commission + total_shipping_fee, 2) AS platform_revenue 
from a order by order_month;

WITH order_level AS (
    SELECT
        o.order_id,
        -- Platform earns commission + shipping fee only on delivered orders
        CASE WHEN o.order_status = 'Delivered'
             THEN p.mrp * o.quantity * (1 - o.discount_pct / 100) * s.commission_pct / 100
                  + COALESCE(o.customer_shipping_fee, 0)
             ELSE 0 END AS platform_revenue,
        -- Discount is a platform cost only when the platform funded it
        CASE WHEN o.order_status = 'Delivered' AND o.discount_funded_by = 'Platform'
             THEN p.mrp * o.quantity * o.discount_pct / 100
             ELSE 0 END AS platform_discount,
        COALESCE(o.logistics_cost, 0)      AS logistics_cost,
        COALESCE(r.return_pickup_cost, 0)  AS return_pickup_cost
    FROM orders_clean o
    JOIN products_clean p ON p.product_id = o.product_id
    JOIN sellers_clean  s ON s.seller_id  = p.seller_id
    LEFT JOIN returns_clean r ON r.order_id = o.order_id
    WHERE o.order_status <> 'Cancelled'
),
totals AS (
    SELECT
        SUM(platform_revenue)   AS platform_revenue,
        SUM(platform_discount)  AS platform_discount,
        SUM(logistics_cost)     AS logistics_cost,
        SUM(return_pickup_cost) AS return_pickup_cost
    FROM order_level
)
SELECT 'Platform revenue' AS item,
       ROUND(platform_revenue, 2) AS amount,
       100.0 AS rs_per_100
FROM totals
UNION ALL
SELECT 'Platform-funded discount', ROUND(platform_discount, 2),
       ROUND(platform_discount * 100 / platform_revenue, 1) FROM totals
UNION ALL
SELECT 'Logistics cost', ROUND(logistics_cost, 2),
       ROUND(logistics_cost * 100 / platform_revenue, 1) FROM totals
UNION ALL
SELECT 'Return pickup cost', ROUND(return_pickup_cost, 2),
       ROUND(return_pickup_cost * 100 / platform_revenue, 1) FROM totals
UNION ALL
SELECT 'Contribution margin',
       ROUND(platform_revenue - platform_discount - logistics_cost - return_pickup_cost, 2),
       ROUND((platform_revenue - platform_discount - logistics_cost - return_pickup_cost) * 100 / platform_revenue, 1)
FROM totals;
 