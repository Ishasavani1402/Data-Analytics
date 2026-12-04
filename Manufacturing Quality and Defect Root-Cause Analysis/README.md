# 🏭 Manufacturing Quality & Defect Root-Cause Analysis

> **Python · pandas · seaborn · Power BI · DAX**
> Finding out *which production line, shift, supplier and defect type* pushed a consumer-electronics manufacturer's defect rate from **1.8% to 3.1%**.

---

## 📌 Table of Contents
1. [Business Problem](#-business-problem)
2. [Objectives](#-objectives)
3. [Dataset](#-dataset)
4. [Tech Stack](#-tech-stack)
5. [Project Structure](#-project-structure)
6. [Methodology](#-methodology)
7. [Key Findings](#-key-findings)
8. [Recommendations](#-recommendations)
9. [Power BI Dashboard](#-power-bi-dashboard)
10. [How to Access & Run](#-how-to-access--run)
11. [Limitations](#-limitations)
12. [Author](#-author)

---

## 🎯 Business Problem

A consumer-electronics manufacturer assembles smartphones and accessories. The Quality Head flagged that the **overall defect rate rose from 1.8% to 3.1% over two quarters**, above the **2% acceptable limit**.

Defects lead to rework cost, customer returns, warranty claims and brand damage. The task is to identify which **production lines, time shifts, supplier materials and defect categories** are driving the increase.

**Real-life example:** think of a restaurant where bad plates jump from 18 to 31 per 1,000. Before fixing anything, you must find out which kitchen, which shift and which ingredient supplier is behind it.

---

## 🧭 Objectives

- Measure how much the defect rate rose between Q1 and Q2 2026.
- Compare Q1 vs Q2 for every **production line, shift, supplier, material and defect category**.
- Find the **hotspots** that explain the increase, and check for interactions (for example supplier × line).
- Quantify the impact on **cost, customer returns and downtime**.
- Give clear, data-backed **recommendations** to the Quality Head.

---

## 📂 Dataset

| Item | Detail |
|---|---|
| File | `dataset/manufacturing_quality_defect_dataset.csv` (raw), `dataset/clean_dataset.csv` (cleaned) |
| Grain | One row = one production batch |
| Size | 900 batches · 18 raw columns (20 after cleaning) |
| Period | 1 Jan 2026 – 30 Jun 2026 (Q1 and Q2, 450 batches each) |
| Volume | 1,000 units inspected per batch → 900,000 units in total |

| Column | Description |
|---|---|
| `batch_id` | Unique batch ID |
| `production_date`, `quarter` | Date of the batch and its quarter (Q1 2026 / Q2 2026) |
| `production_line` | Line A, B, C or D |
| `shift` | Morning, Evening or Night |
| `product_model` | Smartphone X1, X2, Lite, Smartwatch S2, Wireless Earbuds |
| `supplier`, `material` | Material supplier (5) and component supplied (6) |
| `units_inspected`, `good_units`, `defects_found` | Inspection counts (good + defects = inspected) |
| `defect_rate_pct` | Defects ÷ units inspected × 100 |
| `primary_defect_category` | Main defect type (7 categories) |
| `severity` | Minor, Major or Critical |
| `rework_cost_inr`, `scrap_cost_inr` | Cost of repair and of scrapped units (₹) |
| `downtime_minutes` | Line downtime for the batch |
| `customer_returns` | Units returned by customers |
| `production_month`, `production_month_name` | Added during cleaning |

---

## 🛠️ Tech Stack

| Tool | Used for |
|---|---|
| **Python** (pandas, NumPy) | Data cleaning, validation, groupby analysis |
| **Matplotlib, Seaborn** | Charts and heatmaps |
| **Jupyter Notebook** | Analysis and documented insights |
| **Power BI + DAX** | Interactive dashboard and KPI measures |

---

## 🗂️ Project Structure

```
Manufacturing Quality and Defect Root-Cause Analysis/
│
├── dataset/
│   ├── manufacturing_quality_defect_dataset.csv   # raw data
│   └── clean_dataset.csv                          # cleaned data
│
├── notebook/
│   ├── data_clean.ipynb                           # cleaning and validation
│   └── EDA.ipynb                                  # EDA, insights, conclusion
│
├── power Bi/
│   ├── Manufacturing Quality and Defect Root-Cause Analysis.pbix
│   ├── dashboard-1.png
│   └── dashboard-2.png
│
└── README.md
```

---

## 🔬 Methodology

### 1. Data cleaning (`data_clean.ipynb`)
- Standardised column names and trimmed whitespace in text columns.
- Checked **nulls, duplicates and negative values** (none found in the 900 rows).
- Verified data logic: `good_units + defects_found = units_inspected` and `defect_rate_pct` matches defects ÷ units.
- Converted `production_date` to datetime and created `production_month` and `production_month_name`.

### 2. Exploratory analysis (`EDA.ipynb`)
- Correlation heatmap and **IQR outlier detection**. High-defect batches were **kept**, because removing them would hide the problem.
- KPIs: total units, total defects, defect rate, average rework and scrap cost, good-unit rate.
- **Q1 vs Q2 comparison** by shift, line, defect category, supplier × material, supplier and month.
- Severity mix, returns per 1,000 units, cost, returns and downtime impact.

### 3. Dashboard (Power BI)
- Two-page dashboard with KPI cards, a monthly trend, a supplier × material heatmap matrix and slicers.
- DAX measures stored in a **KPI Measures** folder.

---

## 📊 Key Findings

| # | Finding | Evidence |
|---|---|---|
| 1 | **The rise is real and sudden** | Defect rate **1.80% → 3.10%** (+1.3 pp, +72%) on identical volume (450,000 units each quarter). Defects rose from **8,100 to 13,950**. |
| 2 | **It is a step change in April** | Monthly rate: Mar 1.83% → **Apr 3.12%**, then 3.05% and 3.13%. Not a gradual drift. |
| 3 | **Q1 was uniform** | Every line, shift and supplier sat at about 1.7–2.0%. |
| 4 | **Supplier hotspot: Nova Electronics** | 1.88% → **3.81%**; high across all six materials (3.25–4.27%). Its volume share also doubled (18% → 37%). |
| 5 | **Line hotspot: Line B** | 1.82% → **3.88%**. |
| 6 | **Shift hotspot: Night** | 1.80% → **3.42%**. |
| 7 | **Worst combination** | Nova material on Line B: **5.04%** (53 batches). |
| 8 | **Severe batches (≥ 5%)** | 0 in Q1 vs **38 in Q2**: 31 Nova, 31 Line B, 20 Night. |
| 9 | **Broad rise too** | Excluding Nova, Q2 is still 2.69%, above the 2% limit. |
| 10 | **Defect categories** | Charging Failure jumped most (1.73% → 3.40%) and has the highest returns per 1,000 units (1.28). Critical-severity batches doubled (34 → 69). |
| 11 | **Business impact** | Rework + scrap cost **₹18.5 lakh → ₹31.9 lakh (+₹13,36,597, +72.2%)**. Returns 334 → 526 (+192). Downtime +2,069 minutes (≈ 34 hours). |

> Hotspot shares overlap, because Nova, Line B and Night shift often occur in the same batches. Treat them as concentrations, not as separate slices that add to 100%.

---

## ✅ Recommendations

1. **Nova Electronics:** audit incoming material and inspect every lot until its rate falls below 2%. Keep its volume share near the Q1 level (about 18%).
2. **Line B:** investigate what changed in April (tooling, calibration, maintenance, operators). Avoid routing Nova material to Line B until the cause is found.
3. **Night shift:** add a supervisor and a mid-shift quality checkpoint, and review staffing and handover practices.
4. **Charging Failure:** run a targeted root-cause review of charging-port and connector assembly.
5. **Factory-wide:** look into April changes that affect every line (material specification, process or firmware updates). Fixing only the three hotspots will not bring the rate under 2%.
6. **Monitoring:** use weekly control charts by line, shift and supplier with a 2% alert, and a same-day review of any batch at 5% or above.

---

## 📈 Power BI Dashboard

**Page 1 – Overview:** KPI cards, return rate by defect category, monthly defects and defect rate, supplier × material matrix.

![Dashboard page 1](power%20Bi/dashboard-1.png)

**Page 2 – Drill-down:** quarter summary, defect rate by shift and line, severity share by defect category, with slicers.

![Dashboard page 2](power%20Bi/dashboard-2.png)

---

## 🚀 How to Access & Run

### Prerequisites
- Python 3.9 or later
- Jupyter Notebook or JupyterLab
- Power BI Desktop (Windows) to open the `.pbix` file

### Steps

**1. Clone the repository**
```bash
git clone https://github.com/Ishasavani1402/Manufacturing-Quality-and-Defect-Root-Cause-Analysis.git
cd "Manufacturing-Quality-and-Defect-Root-Cause-Analysis"
```

**2. Install the libraries**
```bash
pip install pandas numpy matplotlib seaborn jupyter
```

**3. Update the file paths**
The notebooks read the data from a local path (`D:\Data Analytics\...`). Change it to your own location, or to a relative path:
```python
df = pd.read_csv('dataset/clean_dataset.csv')
```

**4. Run the notebooks in this order**
```bash
jupyter notebook
```
1. `notebook/data_clean.ipynb` – cleans the raw data and writes `clean_dataset.csv`
2. `notebook/EDA.ipynb` – analysis, insights and conclusion

**5. Open the dashboard**
Open `power Bi/Manufacturing Quality and Defect Root-Cause Analysis.pbix` in Power BI Desktop. If it shows a data-source error, go to *Transform data → Data source settings* and point it at `dataset/clean_dataset.csv` on your machine.

---

## ⚠️ Limitations

- The data is batch-level, with **one primary defect category per batch**. There is no defect-level detail.
- There are no warranty-claim or material-lot columns, so lot-level supplier causes cannot be tested.
- Cost columns are derived from defect counts (about ₹228.5 per defect in both quarters), so cost adds impact size, not independent evidence.
- Supplier × material cells are small (median about 13 batches in Q2), so single-cell rates are **directional**.
- The analysis shows **where** defects concentrate, not **why**. Root causes need investigation on the shop floor.

---

## 👤 Author

**Isha Savani**
Aspiring Data Analyst · Python · SQL · Power BI

- GitHub: [@Ishasavani1402](https://github.com/Ishasavani1402)
- LinkedIn: *https://www.linkedin.com/in/isha-savani-582a03248/*

⭐ If you found this project useful, please star the repository.
