# 🏦 Digital Banking Customer and Product Analytics

An end-to-end customer analytics project for a mobile-first digital bank: which customers use multiple products, which are dormant, and how transaction behaviour differs across customer segments, to support the next **cross-sell campaign**.

![Dashboard](power%20Bi/dashboard.png)

---

## 📌 Business Problem

A digital bank offers **savings accounts, fixed deposits (FD), credit cards and personal loans**. Opening an account is easy; getting customers to *use* it and *add products* is the hard part.

The Head of Retail Banking wants answers to three questions:

| # | Question | Real-life meaning |
|---|---|---|
| 1 | Which customers use **multiple products**? | Rahul has savings + FD + card (sticky). Priya has savings only (easy to lose). |
| 2 | Which customers are **dormant**? | Amit opened an account, deposited Rs 500 and never came back. |
| 3 | How does **transaction behaviour differ across segments**? | Do students, salaried people and business owners need different offers? |

**Goal:** turn the answers into a targeted audience, so the bank messages 500 relevant customers instead of all 1,420.

---

## 📂 Dataset

| Item | Detail |
|---|---|
| Source file | `datasets/digital_bank_customers.csv` |
| Raw size | 1,448 rows x 18 columns |
| After cleaning | 1,420 unique customers x 21 columns (`clean_dataset.csv`) |
| Period | Signups 2023-2026, last transactions up to 30 Nov 2026 |
| Reference date | 11 Dec 2026 (used for all recency calculations) |

**Key columns:** `customer_id`, `age`, `city`, `acquisition_channel`, `employment_type`, `income_bracket`, `account_status` (Active / Dormant / Closed), `products_held`, `has_fixed_deposit`, `has_credit_card`, `has_personal_loan`, `last_transaction_date`, `avg_monthly_txn_amount`, `monthly_txn_count`, `savings_balance`.

> The dataset appears to be simulated (e.g. names do not match gender, students appear in the >25L income bracket). Findings demonstrate the analysis method and should not be read as real banking statistics.

---

## 🛠️ Tools

- **Python:** pandas, numpy, matplotlib, seaborn, scipy (data cleaning, EDA, significance tests)
- **Power BI + DAX:** interactive dashboard with city, account-status and employment-type slicers
- **Jupyter Notebook:** reproducible analysis

---

## 📁 Project Structure

```
Digital Banking Customer and Product Analytics/
├── datasets/
│   ├── digital_bank_customers.csv     # raw data
│   └── clean_dataset.csv              # cleaned data used in EDA and Power BI
├── notebook/
│   ├── data_clean.ipynb               # cleaning and feature engineering
│   └── EDA.ipynb                      # analysis, insights, recommendations
├── power Bi/
│   ├── Digital Banking Customer and Product Analytics.pbix
│   └── dashboard.png
└── README.md
```

---

## 🧹 Data Cleaning (key decisions)

| Issue found | Decision | Why |
|---|---|---|
| 28 duplicate `customer_id`s (1,448 -> 1,420 rows) | Kept the first value of each column and averaged `avg_monthly_txn_amount` | Duplicates differed **only** in that column |
| Missing `employment_type` | Labelled `Unknown` | Keeps the customer without guessing |
| Missing `income_bracket` (78) | Labelled `Not Disclosed` | Income is spread evenly across employment types, so filling by mode would invent data |
| Missing amount / count / balance (78 each) | Filled with the **median of the customer's own `account_status`** | A dormant customer (~Rs 13k balance) and an active one (~Rs 2.4L) behave very differently; filling with 0 or a global median distorts averages |
| Impossible dates: 5 in the future, 29 before signup | Set to unknown (null) | A transaction cannot happen before signup or after the extract date |
| Missing `last_transaction_date` | Kept as null | "Not recorded" is different from "never transacted" |


**Features created:** `age_group`, `signup_year`, `signup_month`, `days_since_last_txn`.

---

## 🔍 Key Findings

### 1. Multi-product usage
- **72.3%** of Active customers hold 2+ products (53.0% hold exactly 2, 17.5% hold 3, only **1.9%** hold all 4).
- **329 Active customers (27.7%)** hold only a savings account. They transact as much as multi-product customers (about 26 transactions a month), so they are the most natural cross-sell audience.
- Among Active customers, product count has **no meaningful correlation** with spend, transactions or balance (all between -0.04 and +0.05).

### 2. Dormancy
- **198 dormant customers = 14.3%** of customers who are not closed (1 in 7).
- **All 198 hold only a savings account.** 37.6% of single-product customers are dormant vs **0%** of multi-product customers.
- A typical dormant customer holds about **Rs 12.8k** (Active: Rs 2.43 lakh) and last transacted a median **232 days ago** (Active: 31 days).
- **City is the only segment with a statistically significant difference (p = 0.009):** Jaipur (27.8%) and Kanpur (27.1%) are almost double the overall rate; Mumbai (6.2%) and Bengaluru (7.1%) are lowest.
- Business Owners show the highest dormancy (19.1%) vs Students (10.0%). The gap between those two is significant (p = 0.007), but the overall employment pattern is mild (p = 0.135), so treat it as a watch-list.
- App Store sign-ups have lower dormancy (7.4% vs 15.3% for other channels), a lead worth confirming.

### 3. Transaction behaviour by segment (Active customers)
- Age, employment type and income bracket show **almost no difference** in spend or balance (all p > 0.05 except age vs transaction count: about 27 transactions for ages 41+ vs 24.5 for ages 21-30).
- The real split is **behavioural**: Active customers spend about **Rs 47.7k a month** vs about **Rs 4.7k** for Dormant customers.

### 4. 90-day inactivity check
- Every Active customer with a valid date transacted in the last 90 days (1,121 of 1,121) and no Dormant customer did, so `account_status` is a reliable dormancy flag.

---

## 📊 Power BI Dashboard

The dashboard includes:
- KPI cards: total customers, average monthly transaction amount, average savings balance, personal-loan penetration
- Customers by account status (Active 83.5% / Dormant 13.9% / Closed 2.5%)
- Employment type vs account status
- Employment type: transaction behaviour
- Dormancy rate % by city
- Transaction recency vs account status
- Slicers: city, account status, employment type, last-transaction date

---

## 🎯 Business Recommendations

1. **Run a targeted cross-sell, not a blast.** Rule-based audience from Active customers, one offer each:
   - **Fixed Deposit:** no FD and savings balance in the top 25%
   - **Credit Card:** no card, above-median transactions, income 6L+
   - **Personal Loan:** card holders with above-median transactions, income 6L+ (shortlist only, subject to the bank's credit check)

   Keep a 10% control group to measure real uplift.
2. **Start with the 329 savings-only Active customers.** They are as active as multi-product customers, and single-product customers are where dormancy lives.
3. **Reactivate dormant customers with a separate, low-cost campaign** (push or SMS nudges, small cashback), not loan offers. Start with **Jaipur and Kanpur**, and call the 17 dormant customers holding more than Rs 25,000.
4. **Segment by behaviour and product gap, not by age, income or employment.** Demographics do not separate high-value from low-value customers here.
5. **Add an early-warning flag** when a savings-only customer passes 60 days without a transaction, before the 90-day dormant line.
6. **Fix data quality at source:** 112 customers have a missing or impossible last-transaction date, and 28 of 36 Closed customers still show products.

---

## ▶️ How to Run

```bash
git clone https://github.com/Ishasavani1402/<repo-name>.git
cd "<repo-name>/notebook"
pip install pandas numpy matplotlib seaborn scipy jupyter
jupyter notebook
```

Run `data_clean.ipynb` first (creates `clean_dataset.csv`), then `EDA.ipynb`. Open the `.pbix` file in Power BI Desktop.

---

## 👩‍💻 Author

**Isha**, aspiring Data Analyst
GitHub: [@Ishasavani1402](https://github.com/Ishasavani1402)

*If you found this project useful, consider giving it a ⭐.*
