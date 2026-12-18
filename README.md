# Multi-Source Sales Data Integration & Analytics Warehouse

**ETL pipeline that unifies three differently-formatted ERP exports into one SQL warehouse with KPI reporting.**

![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![SQLite](https://img.shields.io/badge/SQL-SQLite-003B57?logo=sqlite&logoColor=white)
![Excel](https://img.shields.io/badge/Report-Excel-217346)
![Data](https://img.shields.io/badge/data-simulated-orange)

> **Data note:** all data is **simulated**. No real company data is used.

## The problem

After acquisitions, a company ends up with several ERP systems that use different column names, date formats, currencies and customer spellings. This project integrates them into one clean warehouse for reporting.

## What it does

| Stage | Description |
|---|---|
| Extract | Reads 3 ERP exports (different schemas, date formats, USD vs INR) |
| Transform | Standardises columns, dates, currency, customer names and SKUs |
| Validate | Rejects duplicates, missing customers, invalid quantities, missing prices and unknown SKUs, and logs each reason |
| Load | Star schema in SQLite: `fact_sales`, `dim_customer`, `dim_product` |
| Analyse | SQL KPIs with window functions (month-on-month growth, customer ranking, concentration) |
| Report | Excel report with a data-quality sheet |

## Run it

```bash
pip install -r requirements.txt
python pipeline.py
```

## Limitations

- Data is simulated, so results show the method, not real business behaviour.
- The USD to INR rate is a fixed assumption.

## Author

**Aman Demrot** | B.Tech Chemical Engineering, MNIT Jaipur | [GitHub](https://github.com/amandemrot) | [LinkedIn](https://www.linkedin.com/in/aman-demrot-74a1922aa/)