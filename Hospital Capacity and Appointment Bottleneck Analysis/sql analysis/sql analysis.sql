create database hospital;
use hospital;

-- table creation --
create table clean_dataset(
appointment_id varchar(100) primary key , 
patient_id varchar(100) , 
patient_age int not null, 
patient_gender varchar(60) not null , 
facility_name varchar(100) not null,
department varchar(100) not null, 
doctor_name varchar(100) not null, 
appointment_type varchar (100) not null,
booking_date date not null, 
appointment_date date not null, 
lead_time_days int ,
clinic_wait_minutes int ,
consultation_minutes int , 
appointment_status varchar(100) not null , 
dept_daily_capacity int , 
dept_occupancy_pct decimal(12,2) ,
insurance_type varchar(100) , 
satisfaction_score int);

-- add data into table 
set global local_infile = 1;

-- load data local infile

LOAD DATA LOCAL INFILE
'D:/Data Analytics/Hospital Capacity and Appointment Bottleneck Analysis/datasets/clean_dataset.csv'
INTO TABLE clean_dataset
CHARACTER SET utf8mb4
FIELDS TERMINATED BY ','
ENCLOSED BY '"'
LINES TERMINATED BY '\r\n'
IGNORE 1 ROWS
(appointment_id , patient_id , patient_age , patient_gender , facility_name , department , 
doctor_name , appointment_type , @booking_date , @appointment_date , lead_time_days , @clinic_wait_minutes , 
@consultation_minutes , appointment_status , dept_daily_capacity , dept_occupancy_pct , insurance_type , 
@satisfaction_score)
SET
booking_date = STR_TO_DATE(
TRIM(@booking_date),
'%Y-%m-%d'
),
appointment_date = str_to_date(
trim(@appointment_date) , 
'%Y-%m-%d') , 
clinic_wait_minutes = NULLIF(@clinic_wait_minutes, ''),
consultation_minutes = NULLIF(@consultation_minutes, ''),
satisfaction_score = NULLIF(@satisfaction_score, '');

select * from clean_dataset;


-- analaysis --
-- higest dept occupacy for every dpt for all facility
with a as (select facility_name , department , round(avg(dept_occupancy_pct),1) as avg_dept_ocp ,
dense_rank() over(partition by facility_name order by  round(avg(dept_occupancy_pct),1) desc) as high_ocp 
from clean_dataset group by facility_name , department)
select facility_name , department , avg_dept_ocp from a where high_ocp = 1 ;

-- for each hospital which doctore treat higest no of patient --
with a as (select facility_name , doctor_name , count(distinct patient_id) as total_patient_treat , 
dense_rank() over(partition by facility_name order by count(distinct patient_id) desc) as higest_no_patient
from clean_dataset group by facility_name , doctor_name)
select facility_name , doctor_name  , total_patient_treat from a where higest_no_patient = 1; 

-- department wise gender's total appointment --
select department , count(case when patient_gender = 'Male' then 1 end) as male , 
count(case when patient_gender = 'Female' then 1 end)as female , 
count(case when patient_gender = 'Unknown' then 1 end)as unknown_ , 
count(appointment_id) as total_appointment 
from clean_dataset group by department;

-- patient age analysis -- 
select case
WHEN patient_age BETWEEN 1 AND 12 THEN 'Children'
when patient_age BETWEEN 13 AND 19 THEN 'Teenagers'
when patient_age BETWEEN 20 AND 35 THEN 'Young Adults'
when patient_age BETWEEN 36 AND 59 THEN 'Middle-Aged Adults'
when patient_age >= 60 THEN 'Senior Citizens'
else 'Invalid Age'
END AS age_bucket , count(appointment_id) as total_appointment , 
count(distinct patient_id) as total_patient from clean_dataset
group by age_bucket;

-- insurance type wise patient --
select insurance_type , count(distinct patient_id) as total_patient , 
round(count(distinct patient_id) * 100.0  / sum(count(distinct patient_id)) over(),2) as pct_of_total_patient
from clean_dataset group by insurance_type order by pct_of_total_patient desc;