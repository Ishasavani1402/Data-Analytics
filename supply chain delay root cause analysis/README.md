# 🚢 Supply Chain Delay Root-Cause Analysis

> Which stage is really delaying export orders: **suppliers, production, customs or logistics partners?** And how much is it costing the company?

![Python](https://img.shields.io/badge/Python-pandas%20%7C%20seaborn%20%7C%20scipy-blue)
![Power BI](https://img.shields.io/badge/Power%20BI-DAX%20Dashboard-F2C811)
![Status](https://img.shields.io/badge/Status-Completed-brightgreen)

---

## 📌 Business Problem

A mid-size manufacturing company assembles consumer electronics for export. Production delays have increased by **23% over the past two quarters**. Delays cost the company in two ways:

- **Penalty clauses** paid to export customers for late delivery
- **Emergency freight charges** paid to recover late shipments

The Supply Chain Head needs to know whether the delays come from:

1. Late supplier deliveries
2. Internal production bottlenecks
3. Customs clearance issues
4. Logistics partner performance

## 🎯 Objectives

- Measure the delay **caused by each stage** separately, without double counting
- Find the **worst supplier, production line, port and logistics partner**
- Check whether the differences are **statistically significant** (Chi-Square test)
- Track how delays **changed by quarter**
- Show which cause carries the **highest cost** (penalty + emergency freight)
- Recommend where to act first

---

## 🗂️ Project Structure

```
supply-chain-delay-root-cause-analysis/
├── datasets/
│   ├── supply_chain_delay_dataset.csv     # raw data (1,358 rows, 18 columns)
│   └── clean_dataset.csv                  # cleaned data (1,320 rows, 24 columns)
├── notebook/
│   ├── data_clean.ipynb                   # cleaning + feature engineering
│   └── EDA.ipynb                          # analysis, statistical tests, insights
├── power Bi/
│   ├── supply chain delay root cause analysis.pbix
│   └── supply chain delay root cause analysis dashboard.png
└── README.md
```

---

## 📊 Dataset

The dataset is a simulated export-order dataset: **1,320 unique orders** placed between **5 Jan 2026 and 9 Oct 2026**. Each row follows one order through all four stages. The primary key is `order_id`.

| Column | Meaning |
|---|---|
| `order_id` | Unique order number (primary key) |
| `order_date` | Date the customer placed the order |
| `destination_country` | Country the goods are exported to |
| `product_category` | Product ordered (Smart Speaker, Smartwatch, Tablet, etc.) |
| `quantity` | Units ordered |
| `supplier_name` | Component supplier |
| `supplier_promised_date` / `supplier_actual_date` | When the supplier promised vs actually delivered parts |
| `production_line` | Assembly line (Line-1 to Line-5) |
| `production_planned_end_date` / `production_actual_end_date` | Planned vs actual assembly finish |
| `port_of_export` | Port the cargo leaves from |
| `customs_clearance_days` | Days the cargo waited for customs approval |
| `logistics_partner` | Shipping company that carried the cargo |
| `promised_delivery_date` / `actual_delivery_date` | Delivery date promised to the customer vs real delivery |
| `penalty_cost_inr` | Penalty paid to the customer (₹) |
| `emergency_freight_cost_inr` | Extra freight paid to recover a late shipment (₹) |

### Engineered features

| Feature | Formula |
|---|---|
| `delivery_diff_days` | `actual_delivery_date − promised_delivery_date` (total order delay) |
| `supplier_delay_days` | `supplier_actual_date − supplier_promised_date` |
| `production_delay_days` | `production_actual_end_date − production_planned_end_date` |
| `production_only_delay` | `production_delay_days − supplier_delay_days` (never below 0) |
| `customs_delay_days` | `customs_clearance_days − 2` (2 days is the normal clearance time, never below 0) |
| `logistics_delay_days` | `delivery_diff_days − production_delay_days − (customs_clearance_days − 2)` (never below 0) |
| `total_cost` | `penalty_cost_inr + emergency_freight_cost_inr` |
| `share_of_cost` | `total_cost / total cost of all orders × 100` |

---

## 🧹 Data Cleaning (`data_clean.ipynb`)

| Issue found | Action |
|---|---|
| 38 exact duplicate rows | Removed (1,358 → 1,320 rows, `order_id` unique) |
| `supplier_actual_date` null (26) | Filled with `supplier_promised_date` |
| `production_actual_end_date` null (9) | Filled with `production_planned_end_date` |
| `logistics_partner` null (23), `production_line` null (16) | Filled with `Unknown` |
| `quantity` null (11), `customs_clearance_days` null (32) | Filled with the median |
| `penalty_cost_inr` null (14) | Median penalty of orders delayed more than 2 days; remaining nulls set to 0 |
| `emergency_freight_cost_inr` null (13) | Median where delay is above 5 days, otherwise 0 |
| Mixed date formats (`2026-05-16` and `16-05-2026`) | Converted to a single datetime format |
| Inconsistent country names (USA / U.S.A / United States, UK, Holland, UAE) | Standardized to one name per country |
| Supplier name case and spacing | Trimmed and standardized |
| Port name variants (JNPT, Chenai, Cochin) | Mapped to Nhava Sheva (JNPT), Chennai and Kochi |
| 4 negative quantities | Converted to absolute values |

Outliers were **kept on purpose**, because large delays are the signal the analysis is looking for.

---

## 🔍 Method: stage-wise delay, without double counting

The total delay of an order is not caused by one stage alone. If the supplier delivers 4 days late, production also finishes 4 days late, because it had to wait. Blaming production for those 4 days would be wrong.

So each stage is measured on its own:

| Order example | Supplier | Production only | Customs | Logistics | Total |
|---|---|---|---|---|---|
| ORD-A | +4 days | +1 day | +2 days | 0 | 7 days |

For every delayed order, the stage with the most delay days is its **main cause**. Costs are then grouped by main cause. A **Chi-Square test** checks whether the differences between suppliers, partners, lines and ports are real or just chance.

---

## 💡 Key Findings

### 1. Suppliers are the biggest cause of delay cost

| Main cause | Delayed orders | Share of delayed orders | Cost (₹ cr) | Share of cost |
|---|---|---|---|---|
| **Supplier** | 293 | 34.8% | 7.19 | **48.2%** |
| Customs | 229 | 27.2% | 3.84 | 25.7% |
| Production only | 208 | 24.7% | 2.58 | 17.3% |
| Logistics | 113 | 13.4% | 1.31 | 8.8% |

843 of 1,320 orders (63.9%) were delivered late, at a total cost of **₹14.91 cr**. Supplier delays are the main cause of 34.8% of late orders but 48.2% of the cost. Logistics causes only about 11% of the total delay days.

### 2. Suppliers

- **Shenzhen Microtech Components** delays **64.1%** of its orders, roughly 2 in 3, against a company average of 29.5%, with an average delay of 3.9 days. Its orders carry ₹4.94 cr of delay cost (penalty + freight).
- **Guangzhou Battery Works** is the only other supplier above the average, at **45.3%**.
- The other six suppliers are between 12.6% and 27.1%.
- Chi-Square: significant difference between suppliers (p < 0.001).

### 3. Production lines

- **Line-3** delays **55.8%** of orders for its own reasons and **Line-5** delays **39.0%**.
- The other lines delay only 17–20%.
- Chi-Square: significant difference between lines (p < 0.001).

### 4. Customs and ports

- **Kolkata (87.5%)** and **Chennai (68.0%)** take more than 2 days to clear cargo, followed by Kochi at 51.7%.
- Mundra (30.5%) and Nhava Sheva (JNPT, 32.2%) are about 31%.
- Kolkata and Chennai together handle 25% of orders.
- Chi-Square: significant difference between ports (p < 0.001).

### 5. Logistics partners

- **Gati-KWE (32.5%)** and **Allcargo Logistics (29.7%)** are late 3 to 4 times as often as **DHL (8.6%)** and **Maersk (11.4%)**.
- Chi-Square: significant difference between partners (p < 0.001), but logistics causes only about 11% of total delay days.

### 6. Quarterly trend

| Quarter | Orders | Late orders | Average delay |
|---|---|---|---|
| Q1 | 368 | 61.4% | 2.7 days |
| Q2 | 440 | 61.1% | 2.4 days |
| Q3 | 467 | **67.9%** | **3.2 days** |

- The delay rate rose **6.8 percentage points** from Q2 to Q3.
- Penalties rose from **₹3.74 cr to ₹5.19 cr (about 39%)**, while orders grew only 6%.
- About **71% of the increase in delay days came from suppliers**. Shenzhen's late rate went from 59% to 73%.
- Q4 has only 45 orders (data ends on 9 October), so it is not a full quarter.

---

## 📈 Power BI Dashboard

![Dashboard](power%20Bi/supply%20chain%20delay%20root%20cause%20analysis%20dashboard.png)

- **KPI cards:** supply delay 29.47%, logistics delay 17.20%, production delay 30.15%, customs delay 44.32%
- **Charts:** production delay by line, customs delay by port, logistics delay by partner, supply delay by supplier, delay % by quarter
- **Cause table:** delayed orders, order share, cost (₹ cr) and cost share by main cause
- **Slicers:** port of export, production line, supplier name, logistics partner, order date

The `Main Cause` column and the order and cost share measures are built with DAX, so the table updates when a slicer changes.

---

## ✅ Recommendations

In priority order, based on each stage's share of delay cost:

1. **Fix suppliers first.** Shenzhen Microtech and Guangzhou Battery drive the most cost. Add delivery SLAs with penalty-back clauses, keep buffer stock for critical components, and move part of the volume to reliable suppliers such as Bharat Circuits and Pune PCB (about 13% late).
2. **Reduce customs delay at Kolkata and Chennai.** File documents before cargo reaches the port, and send time-critical orders through Mundra or JNPT, where about 31% of orders take more than 2 days.
3. **Fix Line-3 and Line-5.** Review maintenance and capacity, and shift orders to Line-1, Line-2 and Line-4, which are late only 17–20% of the time.
4. **Route urgent, high-penalty orders through DHL or Maersk** instead of Gati-KWE and Allcargo. This is the lowest priority, because logistics causes the smallest share of delay cost.
5. **Set up an early warning.** Because supplier delay flows into production and then into delivery, re-plan production and freight as soon as a supplier misses its date.

---

## ⚠️ Assumptions and Limitations

- The dataset is **simulated** for this project, so findings describe this data, not a real company.
- Customs clearance beyond **2 days** is treated as a delay, because 2 days is the assumed normal time.
- Logistics delay is a **calculated remainder** after removing production and customs delay from the total delay.
- Null supplier and production actual dates were filled with the promised or planned date, which assumes no delay for those 35 rows (about 2.6% of orders).
- Q4 contains only 9 days of orders and should not be compared with a full quarter.
- The 23% increase in the business context is the given background. The quarterly analysis here reports the delay rate, average delay days and penalty cost from the data.

---

## 🛠️ Tech Stack

- **Python:** pandas, numpy, matplotlib, seaborn, scipy (Chi-Square test)
- **Power BI:** DAX measures and calculated columns, interactive dashboard
- **Jupyter Notebook**

## ▶️ How to Run

1. Open `notebook/data_clean.ipynb` and run all cells. It reads `datasets/supply_chain_delay_dataset.csv` and writes `datasets/clean_dataset.csv`.
2. Open `notebook/EDA.ipynb` and run all cells to reproduce the tables, tests and charts.
3. Open `power Bi/supply chain delay root cause analysis.pbix` in Power BI Desktop to explore the dashboard.

Install the dependencies with:

```bash
pip install pandas numpy matplotlib seaborn scipy jupyter
```

## 👩‍💻 Author

**Isha**
GitHub: [Ishasavani1402](https://github.com/Ishasavani1402)
