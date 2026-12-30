# Retail orders: Python to SQL

A small project from raw file to answers. I download a retail orders file from Kaggle, clean it with pandas, load it into PostgreSQL and use SQL to look at products, regions and months.

![How the data moves](architecture.png)

## What it does

1. Downloads [retail orders](https://www.kaggle.com/datasets/ankitbansal06/retail-orders) with the Kaggle tool. It has 9,994 rows.
2. Reads "Not Available" and "unknown" as blanks, and tidies the column names.
3. Works out the discount, sale price and profit.
4. Loads the table into PostgreSQL.
5. Answers five questions: top products, top five by region, 2022 against 2023 by month, best month for each category, and the biggest jump in profit.

## One thing to check

The queries add up `sale_price` and don't use `quantity`. That's right if the price is for the whole order line. If it's the price of one unit, use `SUM(sale_price * quantity)`, because the ranking changes. The file doesn't say which one it is.

## Files

| File | What it is |
|---|---|
| `kaggle.ipynb` | Download, cleaning and loading |
| `Solution.sql` | The five questions |

The diagram says SQL Server. The notebook uses PostgreSQL.
