# 🏥 Hospital Capacity and Appointment Bottleneck Analysis

**End-to-end data analytics project: Python (pandas) · MySQL · Power BI**

Finding where a 3-hospital chain has long appointment queues, and which departments have spare capacity to absorb extra patients.

<p align="center">
  <img src="power%20Bi/dashboard2.png" alt="Power BI dashboard" width="850">
</p>

---

## 📌 Table of Contents
1. [Business Context](#-business-context)
2. [Business Questions](#-business-questions)
3. [Dataset](#-dataset)
4. [Data Dictionary](#-data-dictionary)
5. [Project Structure](#-project-structure)
6. [Tools & Skills](#-tools--skills)
7. [Project Workflow](#-project-workflow)
8. [Key Findings](#-key-findings)
9. [Recommendations](#-recommendations)
10. [Power BI Dashboard](#-power-bi-dashboard)
11. [SQL Analysis](#-sql-analysis)
12. [How to Access and Run This Project](#-how-to-access-and-run-this-project)
13. [Limitations & Future Work](#-limitations--future-work)
14. [Author](#-author)

---

## 🎯 Business Context

A multi-specialty private hospital chain with **three facilities** has a widening gap between appointment demand and capacity.

* Patients report longer wait times.
* Some departments have backlogs of **weeks**, while others run **below 60% occupancy**.
* The **Clinical Operations Director** needs to know **where the bottlenecks are** and **which departments can absorb additional volume**.

Think of it like a shopping mall food court: one counter has a huge queue while the counter next to it is empty. The job is to measure the queues and move the customers.

## ❓ Business Questions

1. Which departments and hospitals have the longest appointment waits (bottlenecks)?
2. Which departments and hospitals have spare capacity?
3. How do long waits affect no-shows, cancellations and patient satisfaction?
4. Which actions will balance demand and capacity across the three hospitals?

## 📂 Dataset

| Item | Detail |
|---|---|
| File | `datasets/hospital_appointments_2026.csv` (raw), `datasets/clean_dataset.csv` (cleaned) |
| Rows | 1,420 raw → **1,385** after removing 35 duplicate rows |
| Columns | 18 |
| Hospitals | 3: Sunrise (Indore), Lakeview (Bhopal), CityCare (Jabalpur) |
| Departments | 10 |
| Doctors | 75 |
| Unique patients | 1,288 |
| Appointment dates | 5 Jan 2026 – 1 Dec 2026 |

> ⚠️ **Note:** This is a **synthetic (simulated) dataset** created for learning and portfolio purposes. It is not real patient data, and the findings describe this simulated hospital chain only.

The raw file was deliberately created with data-quality problems (duplicates, nulls, inconsistent text, impossible values) to practise real data cleaning.

## 📖 Data Dictionary

| Column | Description | Example |
|---|---|---|
| `appointment_id` | Unique booking ID (**Primary Key**) | APT-100245 |
| `patient_id` | Patient ID (a patient can book many times) | PAT-24817 |
| `patient_age` | Patient age in years | 38 |
| `patient_gender` | Male / Female / Unknown | Female |
| `facility_name` | Hospital branch | Sunrise Hospital - Indore |
| `department` | Medical specialty | Orthopedics |
| `doctor_name` | Doctor who handled the appointment | Dr. Neha Sharma |
| `appointment_type` | New Consultation, Follow-up, Diagnostic Test, Procedure, Referral Visit | New Consultation |
| `booking_date` | Date the patient booked | 2026-03-02 |
| `appointment_date` | Date of the visit | 2026-03-26 |
| `lead_time_days` | Days between booking and visit (**key bottleneck metric**) | 24 |
| `clinic_wait_minutes` | Minutes waiting in the clinic on the visit day | 35 |
| `consultation_minutes` | Minutes spent with the doctor | 15 |
| `appointment_status` | Completed / No-Show / Cancelled / Rescheduled | Completed |
| `dept_daily_capacity` | Maximum patients a department can see per day | 30 |
| `dept_occupancy_pct` | How full the department is (100 = full, above 100 = overbooked) | 108.6 |
| `insurance_type` | Cash, Private Insurance, Corporate Tie-up, Government Scheme, Unknown | Cash |
| `satisfaction_score` | Patient rating from 1 to 5 | 4 |

## 🗂 Project Structure

```
Hospital Capacity and Appointment Bottleneck Analysis/
│
├── datasets/
│   ├── hospital_appointments_2026.csv     # raw data (1,420 rows)
│   └── clean_dataset.csv                  # cleaned data (1,385 rows)
│
├── notebooks/
│   ├── data_clean.ipynb                   # step 1: data cleaning
│   └── EDA.ipynb                          # step 2: exploratory data analysis
│
├── sql analysis/
│   └── sql analysis.sql                   # step 3: MySQL table creation, load and queries
│
├── power Bi/
│   ├── Hospital Capacity and Appointment Bottleneck Analysis dashboard.pbix
│   ├── dashboard1.png                     # business context page
│   └── dashboard2.png                     # main dashboard page
│
└── README.md
```

## 🛠 Tools & Skills

| Area | Tools |
|---|---|
| Data cleaning and EDA | Python, pandas, NumPy, matplotlib, seaborn, Jupyter Notebook |
| Database and SQL | MySQL 8.0 (window functions, CTEs, CASE, aggregation) |
| Dashboard | Power BI Desktop, DAX measures |
| Skills shown | Data cleaning, outlier handling, correlation analysis, business insight writing, KPI design |

## 🔄 Project Workflow

### 1. Data Cleaning (`notebooks/data_clean.ipynb`)
* **Structural nulls kept:** `satisfaction_score` (265), `consultation_minutes` (265) and `clinic_wait_minutes` (265) are null only for Cancelled, No-Show and Rescheduled appointments, because those patients never visited. They were **not** filled with mean, median or zero.
* **Real nulls filled:**
  * `patient_age` with the median
  * `dept_occupancy_pct` with the **department + facility median**
  * `patient_gender` and `insurance_type` with **"Unknown"** instead of guessing
* **Duplicates:** removed 35 duplicate rows (1,420 → 1,385) and confirmed `appointment_id` is unique.
* **Text standardised:** trimmed spaces, fixed gender (`M`, `F`, `male`, `female` → Male / Female) and department casing (`CARDIOLOGY` → Cardiology).
* **Invalid values fixed:**
  * Ages of 0, -1, 150 and 999 were replaced using the department median.
  * Clinic wait times below 0 or above 120 minutes were set to null (**the row was kept**).
* **Date check:** `booking_date` is never later than `appointment_date`.

### 2. Exploratory Data Analysis (`notebooks/EDA.ipynb`)
* Outlier check with boxplots and the IQR method. Long lead times and 40+ minute procedures are real and were kept.
* Correlation heatmap of waiting, occupancy, capacity and satisfaction.
* KPIs, then analysis by appointment status, department, appointment type, status × type, status × department, **facility × department** and **wait-time bucket**.
* Every chart has a written insight.

### 3. SQL Analysis (`sql analysis/sql analysis.sql`)
Creates the `hospital` database, loads the cleaned CSV and answers business questions in SQL (see [SQL Analysis](#-sql-analysis)).

### 4. Power BI Dashboard (`power Bi/`)
An interactive dashboard on the cleaned data, with slicers and KPI cards (see [Power BI Dashboard](#-power-bi-dashboard)).

## 🔍 Key Findings

**Bottleneck rule used:** a facility–department is a *Bottleneck* when occupancy ≥ 85% **and** average wait ≥ 10 days. It has *Spare Capacity* when occupancy < 60%.

| # | Finding | Evidence |
|---|---|---|
| 1 | **Orthopedics, Cardiology and Neurology are the main bottlenecks** | Occupancy 99.8%, 96.2% and 86.0%; waits of 19.8, 19.0 and 12.6 days |
| 2 | **Sunrise Indore is the most overloaded hospital** | Holds 5 of the 10 bottlenecks. Orthopedics 108.6% occupancy and 24.2-day wait; Cardiology 101.7% and 24.1 days |
| 3 | **10 of 30 facility–department combinations are bottlenecks, 8 are normal, 12 have spare capacity** | Facility × department analysis |
| 4 | **Orthopedics and Cardiology are bottlenecks in all three hospitals** | Even Jabalpur runs at 90.2% and 88.0% |
| 5 | **Some bottlenecks have free capacity in another branch** | Dermatology: Indore 92.4% vs Bhopal 58.8% and Jabalpur 51.2%. Neurology: Indore 95.5% vs Jabalpur 68.9% |
| 6 | **ENT, Pediatrics and Ophthalmology have the most room** | 52–56% occupancy and about 1-day waits |
| 7 | **Long waits cause lost appointments** | At 15+ days: 17.0% no-show vs 4.6% at 0–3 days, and satisfaction 1.5 vs 4.2 |
| 8 | **24.3% of appointments wait more than 14 days** | The average wait is 8.47 days but the median is 4, so the average hides a long tail |
| 9 | **Waiting drives satisfaction, not consultation time** | Satisfaction vs lead time r = -0.83; consultation minutes show almost no correlation (\|r\| < 0.06) |
| 10 | **19.1% of booked slots are lost** | No-show 8.3%, Cancelled 5.6%, Rescheduled 5.3% |

## ✅ Recommendations

1. **Redirect overflow between branches.** Move Indore's Dermatology, Gastroenterology and Neurology demand to Bhopal and Jabalpur. The capacity already exists, so no new doctors are needed.
2. **Add Orthopedics and Cardiology capacity.** Redirecting will not fix these because all three hospitals are above 88%. Add clinic sessions or move doctors from ENT, Pediatrics and General Medicine, which have spare slots.
3. **Target a booking window of 7 days or less.** After 7 days no-shows double (9.8% at 8–14 days), and beyond 14 days satisfaction falls to 1.5.
4. **Overbook the 15+ day waiting group and send reminders.** No-shows reach 17.0% there, so a share of the slots is wasted. Start with Procedures (11.7% no-show) and New Consultations (11.4%).
5. **Monitor with an alert threshold.** Review any department with occupancy ≥ 85% and a wait of ≥ 10 days every month. Today that is 10 facility–department pairs.

## 📊 Power BI Dashboard

The `.pbix` file has two pages:
* **Introduction:** business context
* **Main dashboard:** KPI cards, a status donut chart, a cancelled/no-show % by wait-bucket chart, appointments by department, and a detail table with slicers for appointment status, hospital, department and wait bucket

**KPI cards:** appointment wait days (8.47), department occupancy (75.18%), total patients (1,288), total appointments (1,385).

| Business context page | Main dashboard |
|---|---|
| <img src="power%20Bi/dashboard1.png" width="420"> | <img src="power%20Bi/dashboard2.png" width="420"> |

## 🗃 SQL Analysis

`sql analysis/sql analysis.sql` creates the `hospital` database and `clean_dataset` table (with `appointment_id` as the **primary key**), loads the CSV with `LOAD DATA LOCAL INFILE`, then answers:

| Question | SQL concepts |
|---|---|
| Which department has the highest average occupancy in each hospital? | CTE, `DENSE_RANK()` |
| Which doctor treated the most unique patients in each hospital? | CTE, `DENSE_RANK()`, `COUNT(DISTINCT)` |
| How many appointments per department, split by gender? | Conditional `COUNT(CASE WHEN ...)` |
| How are appointments and patients spread across age groups? | `CASE` bucketing |
| What share of patients uses each insurance type? | Window `SUM() OVER()` |

## 🚀 How to Access and Run This Project

### Option A: Just view it
1. Open the notebooks on GitHub: `notebooks/data_clean.ipynb` and `notebooks/EDA.ipynb` (outputs and charts are already saved).
2. Look at the dashboard screenshots in `power Bi/`.
3. Read the SQL queries in `sql analysis/sql analysis.sql`.

### Option B: Run it yourself

**1. Clone the repository**
```bash
git clone https://github.com/Ishasavani1402/Data-Analytics/tree/main/Hospital%20Capacity%20and%20Appointment%20Bottleneck%20Analysis
```

**2. Install Python packages** (Python 3.9+)
```bash
pip install pandas numpy matplotlib seaborn jupyter
```

**3. Run the notebooks in order**
```bash
jupyter notebook
```
1. Open `notebooks/data_clean.ipynb` and run all cells. It reads the raw CSV and writes `clean_dataset.csv`.
2. Open `notebooks/EDA.ipynb` and run all cells.

**4. Run the SQL analysis** (MySQL 8.0)
1. Enable local file loading: `SET GLOBAL local_infile = 1;`, and connect your client with local infile enabled (for MySQL Workbench, add `OPT_LOCAL_INFILE=1` under Connection → Advanced).
2. Open `sql analysis/sql analysis.sql`.
3. Change the path inside `LOAD DATA LOCAL INFILE` to where `clean_dataset.csv` is on your computer.
4. Run the script from top to bottom. Use `'\n'` instead of `'\r\n'` for line endings if you are on Mac or Linux.

**5. Open the Power BI dashboard**
1. Install [Power BI Desktop](https://powerbi.microsoft.com/desktop/) (Windows).
2. Open `power Bi/Hospital Capacity and Appointment Bottleneck Analysis dashboard.pbix`.
3. If Power BI asks about the data source, go to **Home → Transform data → Data source settings** and point it to `datasets/clean_dataset.csv` on your computer, then click **Refresh**.

## ⚠️ Limitations & Future Work

* The data is **synthetic**, so results illustrate the method rather than a real hospital.
* `dept_occupancy_pct` is a department-level value repeated on each appointment row, so correlations show patterns but not proof of cause.
* The analysis covers Jan–Dec 2026 only, so seasonal effects over several years are not tested.
* Future work:
  * Add a facility × department bottleneck status visual to the dashboard.
  * Forecast monthly demand.
  * Estimate how many extra clinic sessions Orthopedics and Cardiology need to bring waits under 7 days.
  * Build a no-show prediction model.

## 👩‍💻 Author

**Isha**
Aspiring Data Analyst

* GitHub: [@Ishasavani1402](https://github.com/Ishasavani1402)
* LinkedIn: *https://www.linkedin.com/in/isha-savani-582a03248/*

⭐ If you found this project useful, please star the repository.
