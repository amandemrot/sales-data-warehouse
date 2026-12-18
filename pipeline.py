"""
Multi-Source Sales Data Integration & Analytics Warehouse (SIMULATED DATA)

ETL pipeline: 3 ERP exports with different formats -> clean and validate ->
star-schema SQLite warehouse -> SQL KPIs -> Excel report.
Run: python pipeline.py
"""
import sqlite3
from pathlib import Path

import numpy as np
import pandas as pd

SEED = 42
RAW, OUT, DB = Path("raw_data"), Path("outputs"), "warehouse.db"
USD_INR = 83.0  # assumption


def messy(names, rng, frac=0.2):
    s = names.astype(object).copy()
    hit = rng.random(len(s)) < frac
    s[hit] = [rng.choice([x.upper(), x.lower(), "  " + x + " "]) for x in s[hit]]
    return s


def make_sources(rng):
    skus = [f"SKU{i:03d}" for i in range(1, 41)]
    products = pd.DataFrame({
        "sku": skus,
        "category": rng.choice(["Packaging", "Labels", "Containers", "Closures"], 40),
        "list_price_inr": np.round(rng.uniform(50, 900, 40), 2)})
    price = dict(zip(products.sku, products.list_price_inr))
    custs = np.array([f"Customer {i:03d}" for i in range(1, 151)])

    def draw(n, lo, hi):
        sku = rng.choice(skus, n)
        return pd.DataFrame({
            "date": pd.Timestamp("2025-01-01") + pd.to_timedelta(rng.integers(0, 365, n), unit="D"),
            "customer": rng.choice(custs[lo:hi], n), "sku": sku,
            "qty": rng.integers(1, 200, n),
            "price": [round(price[s] * rng.uniform(0.9, 1.1), 2) for s in sku]})

    a = draw(2500, 0, 100)
    A = pd.DataFrame({"order_id": [f"A-{i:05d}" for i in range(len(a))],
                      "order_date": a.date.dt.strftime("%Y-%m-%d"),
                      "customer_name": messy(a.customer, rng), "sku": a.sku,
                      "quantity": a.qty, "unit_price_inr": a.price})
    A.loc[rng.choice(len(A), 30, replace=False), "unit_price_inr"] = np.nan
    A = pd.concat([A, A.sample(40, random_state=1)], ignore_index=True)

    b = draw(2000, 50, 150)
    B = pd.DataFrame({"OrderNo": [f"B-{i:05d}" for i in range(len(b))],
                      "Date": b.date.dt.strftime("%d/%m/%Y"),
                      "Customer": messy(b.customer, rng), "ItemCode": b.sku.str.lower(),
                      "Qty": b.qty, "Rate_USD": np.round(b.price / USD_INR, 2)})
    B.loc[rng.choice(len(B), 30, replace=False), "Customer"] = np.nan
    B.loc[rng.choice(len(B), 20, replace=False), "ItemCode"] = "sku999"

    c = draw(1500, 25, 125)
    C = pd.DataFrame({"ref": [f"C-{i:05d}" for i in range(len(c))],
                      "dt": c.date.dt.strftime("%d-%b-%Y"),
                      "client": messy(c.customer, rng), "product": c.sku,
                      "units": c.qty, "total_inr": np.round(c.qty * c.price, 2)})
    neg = rng.choice(len(C), 25, replace=False)
    C.loc[neg, "units"] = -C.loc[neg, "units"]

    RAW.mkdir(exist_ok=True)
    A.to_csv(RAW / "erp_a_orders.csv", index=False)
    B.to_csv(RAW / "erp_b_orders.csv", index=False)
    C.to_csv(RAW / "erp_c_orders.csv", index=False)
    products.to_csv(RAW / "product_master.csv", index=False)


def standardise():
    A = pd.read_csv(RAW / "erp_a_orders.csv")
    B = pd.read_csv(RAW / "erp_b_orders.csv")
    C = pd.read_csv(RAW / "erp_c_orders.csv")
    a = pd.DataFrame({"order_id": A.order_id,
                      "order_date": pd.to_datetime(A.order_date, format="%Y-%m-%d"),
                      "customer": A.customer_name, "sku": A.sku, "qty": A.quantity,
                      "revenue_inr": A.quantity * A.unit_price_inr, "source": "ERP_A"})
    b = pd.DataFrame({"order_id": B.OrderNo,
                      "order_date": pd.to_datetime(B.Date, format="%d/%m/%Y"),
                      "customer": B.Customer, "sku": B.ItemCode, "qty": B.Qty,
                      "revenue_inr": B.Qty * B.Rate_USD * USD_INR, "source": "ERP_B"})
    c = pd.DataFrame({"order_id": C.ref,
                      "order_date": pd.to_datetime(C.dt, format="%d-%b-%Y"),
                      "customer": C.client, "sku": C["product"], "qty": C.units,
                      "revenue_inr": C.total_inr, "source": "ERP_C"})
    df = pd.concat([a, b, c], ignore_index=True)
    raw_names = int(df.customer.nunique())
    df["customer"] = df.customer.map(
        lambda x: " ".join(str(x).split()).title() if pd.notna(x) else np.nan)
    df["sku"] = df.sku.str.strip().str.upper()
    return df, raw_names


def validate(df, valid_skus):
    rejects = []

    def rule(d, mask, reason):
        rejects.append(d[mask].assign(reject_reason=reason))
        return d[~mask]

    df = rule(df, df.duplicated("order_id"), "Duplicate order")
    df = rule(df, df.customer.isna(), "Missing customer")
    df = rule(df, df.qty <= 0, "Invalid quantity")
    df = rule(df, df.revenue_inr.isna(), "Missing price")
    df = rule(df, ~df.sku.isin(valid_skus), "Unknown SKU")
    return df.reset_index(drop=True), pd.concat(rejects, ignore_index=True)


def load(df, products):
    cust = pd.DataFrame({"customer_name": sorted(df.customer.unique())})
    cust.insert(0, "customer_key", range(1, len(cust) + 1))
    m = df.merge(cust, left_on="customer", right_on="customer_name")
    fact = pd.DataFrame({
        "order_id": m.order_id, "order_date": m.order_date.dt.strftime("%Y-%m-%d"),
        "order_month": m.order_date.dt.strftime("%Y-%m"), "customer_key": m.customer_key,
        "sku": m.sku, "qty": m.qty, "revenue_inr": m.revenue_inr.round(2), "source": m.source})
    con = sqlite3.connect(DB)
    for name, t in {"dim_customer": cust, "dim_product": products, "fact_sales": fact}.items():
        t.to_sql(name, con, if_exists="replace", index=False)
    con.close()


def sql(q):
    con = sqlite3.connect(DB)
    d = pd.read_sql(q, con)
    con.close()
    return d


def write_excel(sheets, path):
    with pd.ExcelWriter(path, engine="openpyxl") as xl:
        for name, d in sheets.items():
            d.to_excel(xl, sheet_name=name, index=False)
            ws = xl.sheets[name]
            ws.freeze_panes = "A2"
            for col in ws.columns:
                w = max(len(str(c.value)) if c.value is not None else 0 for c in col)
                ws.column_dimensions[col[0].column_letter].width = min(w + 3, 40)


def main():
    OUT.mkdir(exist_ok=True)
    rng = np.random.default_rng(SEED)
    print("1/4 Generating 3 simulated ERP exports ...")
    make_sources(rng)
    print("2/4 Extracting and standardising ...")
    df, raw_names = standardise()
    products = pd.read_csv(RAW / "product_master.csv")
    total_raw = len(df)
    print("3/4 Validating and loading the warehouse ...")
    clean, rej = validate(df, set(products.sku))
    load(clean, products)
    print("4/4 SQL KPIs and Excel report ...")

    monthly = sql("""WITH m AS (SELECT order_month, SUM(revenue_inr) AS revenue
                     FROM fact_sales GROUP BY order_month)
                     SELECT order_month, ROUND(revenue, 0) AS revenue_inr,
                     ROUND(100.0 * (revenue - LAG(revenue) OVER (ORDER BY order_month))
                           / LAG(revenue) OVER (ORDER BY order_month), 1) AS mom_growth_pct
                     FROM m ORDER BY order_month""")
    cat_src = sql("""SELECT p.category, f.source, ROUND(SUM(f.revenue_inr), 0) AS revenue_inr
                     FROM fact_sales f JOIN dim_product p USING (sku)
                     GROUP BY p.category, f.source ORDER BY p.category, f.source""")
    by_src = sql("""SELECT source, COUNT(*) AS orders, ROUND(SUM(revenue_inr), 0) AS revenue_inr
                    FROM fact_sales GROUP BY source""")
    top = sql("""SELECT c.customer_name, ROUND(SUM(f.revenue_inr), 0) AS revenue_inr,
                 RANK() OVER (ORDER BY SUM(f.revenue_inr) DESC) AS rank
                 FROM fact_sales f JOIN dim_customer c USING (customer_key)
                 GROUP BY c.customer_name ORDER BY revenue_inr DESC LIMIT 10""")
    multi = int(sql("""SELECT COUNT(*) AS n FROM (SELECT customer_key FROM fact_sales
                       GROUP BY customer_key HAVING COUNT(DISTINCT source) > 1)""")["n"][0])
    total = float(sql("SELECT SUM(revenue_inr) AS t FROM fact_sales")["t"][0])
    n_clean = int(sql("SELECT COUNT(DISTINCT customer_key) AS n FROM fact_sales")["n"][0])
    rs = rej.groupby("reject_reason").size()
    dq = rej.groupby(["source", "reject_reason"]).size().reset_index(name="rows")
    peak = monthly.sort_values("revenue_inr", ascending=False).iloc[0]

    lines = [
        f"Source systems integrated: 3 (ERP_A, ERP_B, ERP_C), {total_raw:,} raw rows",
        f"Loaded to warehouse: {len(clean):,} rows ({100 * len(clean) / total_raw:.1f}%); rejected: {len(rej):,}",
        "Rejected by rule: " + ", ".join(f"{k} {v}" for k, v in rs.items()),
        f"Customer name variants: {raw_names} raw names -> {n_clean} unique customers after cleaning",
        f"Customers buying from 2+ systems (invisible before integration): {multi}",
        f"Total revenue: Rs {total:,.0f}; top 10 customers = {100 * top.revenue_inr.sum() / total:.1f}% of revenue",
        f"Peak month: {peak.order_month} (Rs {peak.revenue_inr:,.0f})"]
    summary = "\n".join(lines)
    write_excel({"Summary": pd.DataFrame({"result": lines}), "Monthly_Revenue": monthly,
                 "Category_by_Source": cat_src, "Revenue_by_Source": by_src,
                 "Top_Customers": top, "Data_Quality": dq, "Rejected_Rows": rej},
                OUT / "sales_report.xlsx")
    (OUT / "RESULTS.md").write_text("```\n" + summary + "\n```\n")
    print("\n================ RESULTS (copy these) ================")
    print(summary)
    print("======================================================")


if __name__ == "__main__":
    main()