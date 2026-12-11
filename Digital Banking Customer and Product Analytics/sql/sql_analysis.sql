create database bank_customer_analysis;
use bank_customer_analysis; 

create table bank(
customer_id varchar(200) primary key , 
customer_name varchar (100) not null, 
age int not null, 
gender varchar (100) not null, 
city varchar (100) not null, 
signup_date date not null, 
acquisition_channel varchar (100) not null, 
employment_type varchar(100) not null, 
income_bracket varchar(100) , 
account_status varchar(100) not null, 
products_held int not null, 
has_fixed_deposit boolean , 
has_credit_card  boolean ,
has_personal_loan boolean , 
last_transaction_date date , 
avg_monthly_txn_amount decimal (10 , 2) , 
monthly_txn_count int not null , 
savings_balance decimal (10,2) , 
age_group varchar(100) not null , 
signup_year varchar(100) , 
signup_month int);

-- data load --

 set global local_infile = 1;
 
 load data local infile
 'D:/Data Analytics/Digital Banking Customer and Product Analytics/datasets/clean_dataset.csv'
 into table bank
 fields terminated by ','
 enclosed by '"'
 lines terminated by '\n'
 ignore 1 rows
 (customer_id, customer_name, age , gender , city, @signup_date, acquisition_channel, 
 employment_type, @income_bracket, account_status , products_held , has_fixed_deposit , 
 has_credit_card, has_personal_loan, @last_transaction_date, avg_monthly_txn_amount, 
monthly_txn_count, savings_balance, age_group, 
signup_year,signup_month)

SET
signup_date = STR_TO_DATE(
TRIM(@signup_date),
'%Y-%m-%d'
), 
income_bracket = NULLIF(@income_bracket, ''),
last_transaction_date = STR_TO_DATE(
    NULLIF(TRIM(@last_transaction_date), ''),
    '%Y-%m-%d'
);

select * from bank;
truncate table bank;

-- analysis -- 
-- top 5 customer by transaction activity in each year -- 
with a as (select signup_year , customer_id , customer_name , round(avg(monthly_txn_count),2) as avg_monthly_txn_count , 
round(avg(avg_monthly_txn_amount),2) as monthly_txn_amnt , last_transaction_date ,
dense_rank() over(partition by signup_year order by round(avg(avg_monthly_txn_amount),2) desc) as higest_txn_cnt 
from bank group by customer_id , customer_name)
select * from a where higest_txn_cnt between 1 and 5;


