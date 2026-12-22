# Automotive Dealer Network Performance Benchmarking

> **Python (pandas) · Power BI · DAX**
> Benchmarking 150 dealers on vehicle sales, aftersales revenue and customer satisfaction (CSI), to find the best practices that top dealers follow and the rest of the network can copy.

![Main dashboard](power%20Bi/dashboard%201.png)

---

## Table of Contents

1. [Business Problem](#1-business-problem)
2. [Questions This Project Answers](#2-questions-this-project-answers)
3. [Headline Findings](#3-headline-findings)
4. [Dataset](#4-dataset)
5. [Data Cleaning](#5-data-cleaning)
6. [Analysis and Key Insights](#6-analysis-and-key-insights)
7. [Power BI Dashboard](#7-power-bi-dashboard)
8. [Recommendations](#8-recommendations)
9. [Limitations](#9-limitations)
10. [Project Structure](#10-project-structure)
11. [How to Access and Run This Project](#11-how-to-access-and-run-this-project)
12. [Author](#12-author)

---

## 1. Business Problem

> An automotive OEM has a network of **150 dealer partners across India**. The National Sales Head wants a standardised analytics view to compare dealer performance on **vehicle sales (units sold vs target)**, **aftersales revenue (service and parts)**, and **customer satisfaction (CSI scores)**. Some dealers are consistently outperforming the network average, and the OEM wants to identify **best-practice patterns** that can be shared across the network.

**In plain words:** a car company sells through 150 showrooms owned by local businessmen. Every showroom reports its numbers in its own way. The Sales Head wants one common scorecard to compare them fairly, to see who is doing best and *why*, so that the other showrooms can copy what works.

**Example:** if a Nagpur showroom has very happy customers because it picks up and drops cars for servicing, the company can tell the other 149 dealers to try the same.

---

## 2. Questions This Project Answers

| # | Question | Where |
|---|---|---|
| 1 | How many dealers met their car sales target (units sold vs target)? | EDA, Dashboard page 1 |
| 2 | Which dealers earn the most from car sales and from service plus parts? | EDA, Dashboard page 1 |
| 3 | Which dealer completes the most service jobs, and which has the most trained technicians? | EDA, Dashboard page 1 |
| 4 | Do pickup and drop service and a 24-hour follow-up call improve customer satisfaction (CSI)? | EDA, Dashboard page 2 |
| 5 | Which dealer is best each month on technicians, service jobs and CSI? | EDA |
| 6 | Which dealers consistently outperform the network average? | EDA, Dashboard page 3 |
| 7 | What do those dealers do differently, and what should the network copy? | EDA, Recommendations |

---

## 3. Headline Findings

- **Only 21 of 150 dealers (14%)** met their sales target in the last 6 months. Over the full 18 months, the network sold 176,472 cars against a combined target of 191,747 (about 92%).
- **Pickup and drop service** is linked to about **7 points higher CSI** (82.6 vs 75.8), and a **24-hour follow-up call** to about **5 points higher** (79.9 vs 74.9). Only 34 of 150 dealers (22.67%) offer pickup and drop.
- **55 dealers (37%)** beat the network average on at least two of the three KPIs in at least 12 of 18 months, and **17** do it on all three. Most are small-city dealers (25 Tier-3, 16 Tier-2, 14 Metro), so size is not what separates them.
- Compared with the other dealers, these 55 offer **pickup and drop seven times as often** (49% vs 7%) and call back within 24 hours more often (68% vs 40%).
- The number of technicians and the volume of service jobs have **almost no link with CSI** (correlation 0.09 and -0.06), so hiring more staff alone will not make customers happier.

---

## 4. Dataset

| Item | Detail |
|---|---|
| Raw file | `datasets/dealer_performance_raw.csv` (2,745 rows, 18 columns) |
| Clean file | `datasets/clean_dataset.csv` (2,700 rows, 18 columns, no nulls, no duplicates) |
| Grain | One row per dealer per month |
| Coverage | 150 dealers, 18 months (Jan 2025 to Jun 2026), 22 states, 60 cities, 4 regions |
| Dealer tiers | Metro (40 dealers), Tier-2 (44 dealers), Tier-3 (66 dealers) |
| Primary key | `record_id` (raw file). In the clean file, `dealer_id` + `report_month` is unique. |

### Data dictionary

| Column | Meaning | Example |
|---|---|---|
| `record_id` | Unique row number | REC-0001 |
| `dealer_id` | Dealer code (repeats every month) | DLR-014 |
| `dealer_name` | Showroom name | Mehta Motor Works |
| `city` / `state` / `region` | Location and the OEM's sales zone (North, South, East, West) | Mumbai / Maharashtra / West |
| `dealer_tier` | City size: Metro, Tier-2 or Tier-3 | Metro |
| `report_month` | Month of the data | 2025-10-01 |
| `sales_target_units` | Cars the dealer was asked to sell that month | 100 |
| `units_sold` | Cars actually sold | 110 |
| `vehicle_revenue_lakh` | Income from car sales (₹ lakh) | 1,295.10 |
| `service_jobs_completed` | Cars serviced that month | 477 |
| `service_revenue_lakh` | Income from servicing (₹ lakh) | 44.70 |
| `parts_revenue_lakh` | Income from spare parts (₹ lakh) | 24.72 |
| `csi_score` | Customer satisfaction score (0 to 100) from the follow-up survey | 82.5 |
| `trained_technicians` | Number of certified mechanics | 21 |
| `pickup_drop_service` | Dealer collects and returns the car for service (Yes / No) | Yes |
| `followup_within_24hrs` | Dealer called the customer within 24 hours of service (Yes / No) | Yes |

> 1 lakh = 100,000, and 100 lakh = 1 crore. Revenue is shown in lakh to match the dashboard.

| Total over 18 months | Value (₹ lakh) | Approx. value |
|---|---|---|
| Vehicle revenue | 16,71,258 | ₹16,713 crore |
| Service revenue | 51,465 | ₹515 crore |
| Parts revenue | 30,874 | ₹309 crore |

---

## 5. Data Cleaning

Notebook: [`notebooks/data_clean.ipynb`](notebooks/data_clean.ipynb)

| Problem found in the raw data | How it was handled |
|---|---|
| Nulls: `csi_score` 80, `parts_revenue_lakh` 55, `trained_technicians` 50, `followup_within_24hrs` 45, `units_sold` 30, `dealer_name` 8, `city` 8 | Numeric columns filled with the **same dealer's mean**. Text columns filled with the **same dealer's most common value** (mode). |
| 45 duplicate rows (same `dealer_id` and `report_month`, different `record_id`) | Removed with `drop_duplicates(['dealer_id','report_month'])`. Shape went from 2,745 to **2,700** rows. |
| Impossible values: `units_sold` above twice the target, and `csi_score` of 0 or above 100 | Set to null **before** filling, so wrong values do not distort the dealer mean. |
| Mixed date formats (`2025-01-01` and `01-01-2025`) | Parsed in both formats and combined into one datetime column. |
| Inconsistent text: `Y` / `yes` / `N` / `no`, region in upper or lower case, city in lower case, `Bangalore` and `Bengaluru` | Standardised to `Yes` / `No`, title case and `Bengaluru`. |
| Extra spaces in text columns | Stripped. |
| Negative values and outliers | Checked with a negative-value test, box plots and the IQR method. IQR was used to **inspect** outliers, not to delete rows, because very high CSI or sales values from top dealers are real. |

Result: **2,700 rows × 18 columns, 0 nulls, 0 duplicate dealer-month rows.**

---

## 6. Analysis and Key Insights

Notebook: [`notebooks/EDA.ipynb`](notebooks/EDA.ipynb)

Most dealer comparisons use the **last 6 months (Jan to Jun 2026)** as the snapshot window.

### 6.1 Correlation overview
- Sales target and units sold move together (0.98). Service jobs and service revenue (0.95) and parts and service revenue (0.98) do too.
- Trained technicians relate strongly to volume and revenue (0.79 to 0.85), but have almost no link with CSI (0.09).
- These relationships mostly show dealer size, so larger showrooms have more of everything.

### 6.2 Car sales vs target
- **21 of 150 dealers (14%)** met their target. **86% of the network is below target.**
- Top three: **Kohli Drive Motors (Mysuru) 112.4%** (563 sold vs 501 target), **Shah Auto Hub (Chennai) 109.2%** and **Reddy Auto Plaza (Vijayawada) 108.5%**.

### 6.3 Vehicle revenue
- Highest: **Iyer Motors (Hyderabad), 11,291 lakh**, then Mehta Motor Works (Mumbai, 10,195 lakh) and Kulkarni Motors (Chennai, 9,974 lakh).
- All top 10 are Metro showrooms, so this ranking shows scale.

### 6.4 Service and parts revenue
- Highest: **Kulkarni Motors (Chennai), 499.19 lakh**, then Mehta Motor Works (491.70 lakh) and Pawar Cars (Delhi, 485.97 lakh).
- Service brings in about **62%** of aftersales income and parts about **38%**.

### 6.5 Service jobs and technicians
- Most service jobs: **Mehta Motor Works (Mumbai), 3,602**.
- Most trained technicians (average): **Chauhan Car World (Chennai), 22.83**.
- The dealer with the most jobs is not the one with the most technicians, so workshops differ in productivity.

### 6.6 What drives customer satisfaction (CSI)

| Practice | Average CSI with it | Average CSI without it | Difference | Correlation with CSI |
|---|---|---|---|---|
| Pickup and drop service | 82.64 | 75.75 | **+6.9** | 0.50 |
| 24-hour follow-up call | 79.90 | 74.93 | **+5.0** | 0.43 |

Top CSI dealers (last 6 months):

| Dealer | City | Average CSI | Pickup and drop | Follow-up within 24 hrs |
|---|---|---|---|---|
| Kohli Drive Motors | Mysuru | 91.83 | 100% | 100% |
| Thakur Car World | Bengaluru | 90.87 | 100% | 83% |
| Patil Auto Hub | Patna | 89.45 | 100% | 83% |
| Patil Car World | Patna | 89.27 | 100% | 83% |
| Hegde Cars Pvt Ltd | Thrissur | 89.20 | 100% | 100% |

All five top dealers offer pickup and drop.

### 6.7 Best dealer in each month
- **Technicians and service jobs:** the overall monthly winners are always Metro dealers (technicians: Mishra Automobiles 9 months, Thakur Car World 8, Chauhan Car World 8. Service jobs: Saxena Auto Wheels 5, Mehta Motor Works 4).
- **Tier-wise winners** tell a fairer story: Hegde Cars (Thrissur, Tier-3) has the most technicians in its tier in all 18 months, and Khanna Automobiles (Guwahati, Tier-2) in 14.
- **CSI:** winners come from every tier. **Thakur Car World (Bengaluru) is #1 in Metro in all 18 months**, Kohli Drive Motors (Mysuru) leads Tier-2 in 8, and Hegde Cars leads Tier-3 in 6.

### 6.8 Consistently outperforming the network average

**Method:** for each month, the network average of three KPIs is calculated:
1. **Target achievement %** (units sold ÷ target)
2. **Aftersales revenue per service job** (service plus parts revenue ÷ jobs, in ₹, so a small dealer is comparable to a big one)
3. **CSI score**

A dealer is **consistent** on a KPI if it is above the network average in **at least 12 of 18 months** (2 of every 3 months).

| Result | Dealers |
|---|---|
| Consistent on sales | 47 |
| Consistent on aftersales | 68 |
| Consistent on CSI | 60 |
| Consistent on **all 3** KPIs | **17** |
| Consistent on **2 or more** KPIs | **55** |

Network averages: 92.2% target achievement, ₹12,179 aftersales revenue per job, CSI 77.3.

| | 55 consistent outperformers | Other dealers |
|---|---|---|
| Offer pickup and drop | **49%** | 7% |
| Follow-up within 24 hours | **68%** | 40% |
| Average CSI | **82.5** | 74.3 |
| Target achievement | **98.7%** | 88.5% |

Five dealers beat the network average on all three KPIs in **all 18 months**: Patil Auto Hub (Patna), Hegde Cars (Thrissur), Reddy Auto Plaza (Vijayawada), Dutta Motor Works (Ahmedabad) and Khanna Automobiles (Guwahati).

---

## 7. Power BI Dashboard

File: [`power Bi/Automotive Dealer Network Performance Benchmarking.pbix`](power%20Bi/Automotive%20Dealer%20Network%20Performance%20Benchmarking.pbix)

The report has **three linked pages** with navigation buttons.

### Page 1: Main dashboard
KPI cards, a **gauge for units sold vs target**, top 10 dealers by service jobs and by average trained technicians, and bar charts for vehicle revenue and for service plus parts revenue. Slicers: dealer name and report date.

![Main dashboard](power%20Bi/dashboard%201.png)

### Page 2: CSI analysis
Average and median CSI split by pickup and drop service and by 24-hour follow-up, with a dealer-wise CSI ranking. Slicers: pickup and drop service, follow-up.

![CSI analysis](power%20Bi/dashboard%202.png)

### Page 3: Consistently outperforming the network average
Dealer scorecard showing months above the network average on sales, aftersales and CSI, a **Dealer Status** (consistent on all 3, 2 or 1), and a bar chart of the top consistent dealers against the 12-month threshold line. Slicers: dealer tier and city.

![Consistently outperforming the network average](power%20Bi/dashboard%203.png)

**How the consistency logic works in Power BI:** calculated columns compare each dealer-month with that month's network average (`ALLEXCEPT` on `report_month`). Measures then count the months above average, compare them with `Required Months` (67% of the months in the selected period, 12 of 18), and give a `Dealer Status`.

---

## 8. Recommendations

1. **Roll out pickup and drop service to the 116 dealers without it (77% of the network).** It shows the biggest CSI gap (+6.9 points) and appears in all five top-CSI dealers. Start with the lowest-CSI dealers and use Kohli Drive Motors (Mysuru) and Thakur Car World (Bengaluru) as pilot references.
2. **Make a call within 24 hours of service mandatory.** It adds about 5 CSI points and happens in only about half of dealer-months. It costs little, since it needs only a call script and a daily checklist.
3. **Do not use technician count or service volume as the way to raise CSI.** Neither relates to CSI (correlations of 0.09 and -0.06). Invest in the customer-experience practices above.
4. **Measure dealers within their tier.** The technician and service-job leaders are always Metro dealers, so compare Metro, Tier-2 and Tier-3 separately. Use Hegde Cars (Thrissur) and Khanna Automobiles (Guwahati) as small-city benchmarks.
5. **Study the all-round performers first.** Kohli Drive Motors (Mysuru) leads on target achievement (112.4%) and has the top CSI (91.8), with 100% pickup and 100% follow-up. Patil Auto Hub (Patna), Hegde Cars (Thrissur), Reddy Auto Plaza (Vijayawada), Dutta Motor Works (Ahmedabad) and Khanna Automobiles (Guwahati) beat the network average on all three KPIs in all 18 months.
6. **Close the target gap.** 129 of 150 dealers are below target. The dealers who exceeded target are mostly the ones with top CSI, so improving the customer experience may also help sales.

---

## 9. Limitations

- The dataset is **simulated** for a portfolio project and does not come from a real OEM. Findings show the method, not real-world dealer performance.
- Missing values were filled with each dealer's own average. This keeps the data complete but slightly smooths real month-to-month swings.
- Correlation shows that two things move together, not that one causes the other. A pilot with a few dealers would confirm the effect of pickup and drop and follow-up calls.
- Revenue and job rankings favour large Metro showrooms. Use tier-wise views, or per-job measures, for fair comparison.
- "Consistent" is defined as above the network average in 12 of 18 months. A stricter or softer threshold changes the number of outperformers.

---

## 10. Project Structure

```
Automotive Dealer Network Performance Benchmarking/
├── README.md
├── requirements.txt
├── datasets/
│   ├── dealer_performance_raw.csv      # raw data (2,745 rows)
│   └── clean_dataset.csv               # cleaned data (2,700 rows)
├── notebooks/
│   ├── data_clean.ipynb                # step 1: data cleaning
│   └── EDA.ipynb                       # step 2: analysis and insights
└── power Bi/
    ├── Automotive Dealer Network Performance Benchmarking.pbix
    ├── dashboard 1.png
    ├── dashboard 2.png
    └── dashboard 3.png
```

---

## 11. How to Access and Run This Project

### Requirements
- **Python 3.12 or newer**
- **Jupyter Notebook** or JupyterLab (or VS Code with the Jupyter extension)
- **Power BI Desktop** (free, Windows only) to open the `.pbix` file

### Steps

**1. Clone the repository**
```bash
git clone https://github.com/Ishasavani1402/Automotive-Dealer-Network-Performance-Benchmarking.git
cd Automotive-Dealer-Network-Performance-Benchmarking
```

**2. Create an environment and install the libraries**
```bash
python -m venv venv
venv\Scripts\activate          # Windows
# source venv/bin/activate     # macOS / Linux

pip install -r requirements.txt
pip install notebook
```

Libraries used: pandas 2.3.3, numpy 2.4.0, matplotlib 3.10.8, seaborn 0.13.2.

**3. Run the notebooks in this order** (open them from the `notebooks` folder, because the file paths are relative)
```bash
cd notebooks
jupyter notebook
```
1. `data_clean.ipynb` reads `datasets/dealer_performance_raw.csv` and writes `datasets/clean_dataset.csv`.
2. `EDA.ipynb` reads `datasets/clean_dataset.csv` and produces all the insights.

Choose **Run All** in each notebook.

**4. Open the dashboard**
- Open `power Bi/Automotive Dealer Network Performance Benchmarking.pbix` in Power BI Desktop.
- If Power BI shows a file-path error, go to **Home → Transform data → Data source settings → Change Source**, and select `datasets/clean_dataset.csv`. Then click **Refresh**.
- Use the page buttons at the top to move between the three pages.

Prefer a quick look? The dashboard screenshots are in the `power Bi` folder.

---

## 12. Author

**Isha**
Aspiring Data Analyst · Python · SQL · Power BI

GitHub: [Ishasavani1402](https://github.com/Ishasavani1402)

If you found this project useful, please give the repository a star.
