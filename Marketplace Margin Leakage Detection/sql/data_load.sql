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
group by category order by avg_commision desc