# Digital Banking Customer and Product Analytics

This project explores customer, account, product, and transaction data for a digital bank. It uses Python notebooks for data cleaning and exploratory analysis, and includes a Power BI dashboard. The goal is to identify customer segments for product cross-sell and account reactivation while documenting data-quality issues and analytical limitations.

## Project contents

| Path | Description |
|---|---|
| `datasets/digital_bank_customers.csv` | Source customer dataset (1,448 rows). |
| `datasets/clean_dataset.csv` | Cleaned dataset produced by the cleaning notebook (1,420 unique customers). |
| `notebook/data_clean.ipynb` | Data-quality checks, cleaning, feature preparation, and export of the cleaned CSV. |
| `notebook/EDA.ipynb` | Exploratory analysis, visualizations, customer segmentation, and campaign recommendations. |
| `power Bi/Digital Banking Customer and Product Analytics.pbix` | Power BI report. |
| `power Bi/dashboard.png` | Dashboard preview. |

## Analysis

The notebooks examine:

- Customer and account-status distributions.
- Product ownership and single-product versus multi-product customers.
- Transaction activity, account balances, and transaction recency.
- Customer segments by age, city, acquisition channel, employment type, and income bracket.
- Potential cross-sell and reactivation audiences.

## Run the notebooks

Python 3 and Jupyter are required. From the project directory, install the notebook dependencies:

```bash
python -m pip install pandas numpy matplotlib seaborn scipy jupyter
```

Start Jupyter from the `notebook` directory so the notebooks' relative paths to `datasets` resolve correctly:

```bash
cd notebook
jupyter lab
```

Run `data_clean.ipynb` first to regenerate `datasets/clean_dataset.csv`, then run `EDA.ipynb`. The EDA notebook reads the cleaned CSV.

## Data preparation

The source file contains 1,448 rows and 1,420 distinct customer IDs. The cleaning notebook consolidates duplicate customer records, checks and handles missing or invalid values, validates transaction dates, and adds analysis fields such as age group and signup date parts. It writes the resulting 1,420-customer dataset to `datasets/clean_dataset.csv`.

## Key findings

The results below are those reported in the EDA notebook:

- Of 1,420 customers, 1,186 (83.5%) are Active, 198 (13.9%) Dormant, and 36 (2.5%) Closed.
- 72.3% of Active customers hold at least two products; 329 Active customers hold only a savings account.
- The notebook reports that all 198 Dormant customers are savings-only. This is an association in this dataset, not evidence that holding more products prevents dormancy.
- Dormancy is elevated in Jaipur and Kanpur relative to the overall rate; the notebook recommends validating potential local causes before acting on that observation.
- Age, income, and employment type show limited value as stand-alone campaign targeting criteria compared with account status, product holdings, balances, and transaction activity.

## Recommendations and limitations

The analysis proposes testing targeted product offers for eligible Active customers and running a separate, low-cost reactivation effort for Dormant customers. These are hypotheses for controlled campaign testing, not proven outcomes.

The dataset has no credit score or repayment history, and no time series for measuring changes over time. The notebook also identifies data-quality concerns, including missing or invalid transaction dates and undisclosed income. It notes that the data appears simulated. Treat findings as a demonstration of an analytics workflow, and validate data and hypotheses before making operational or lending decisions.
