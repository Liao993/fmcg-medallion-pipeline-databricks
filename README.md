# FMCG Lakehouse Pipeline on Databricks

When one company buys another, their sales data rarely lines up. This pipeline cleans a newly acquired company's daily order files and merges them into the parent company's monthly sales model, so both can be reported together.

**Stack:** Databricks · PySpark · Delta Lake · Unity Catalog · Amazon S3 · SQL

## The problem

The scenario is a consumer goods company that has acquired a smaller brand, Sports Bar. It uses a [practice dataset from Codebasics](https://codebasics.io/resources/data-engineering-project-using-databricks-free-edition).

| | Parent company | Acquired company |
| --- | --- | --- |
| Reporting level | Monthly | Daily order files |
| Product key | Product code | Its own numeric product ID |
| Data quality | Already modelled | Mixed date formats, invalid customer IDs, missing quantities, duplicates, misspelled cities |

## How it works

```mermaid
flowchart LR
    A[Daily CSVs in S3] --> B[Bronze<br/>raw rows + file metadata]
    B --> C[Silver<br/>cleaned, product codes added]
    C --> D[Gold: acquired company<br/>daily orders]
    D --> E[Gold: parent company<br/>monthly sales]
    E --> F[Reporting view and dashboard]
```

- **Bronze** keeps every raw row with its file name, size and load time.
- **Silver** parses four date formats, removes duplicates and rows with no quantity, and matches products.
- **Gold** holds the daily orders, then rolls them up to months and merges them into the parent table.

Customer, product and price data go through the same three layers.

## Results

From the saved notebook outputs:

| | First load (Jul to Nov 2025) | Incremental load (Dec 2025) |
| --- | ---: | ---: |
| Raw rows read | 51,810 | 9,967 |
| Clean daily orders | 40,811 | 7,834 |
| Monthly rows merged into parent | 3,060 | 612 |

About 21% of raw rows do not reach the clean table. They are duplicates, rows with no quantity, or rows whose product has no match.

The combined data feeds a Databricks sales dashboard:

![Sales dashboard](images/sales_dashboard.png)

*Exported from Databricks. The export hides the axis labels. Revenue is in Indian rupees.*

## Decisions worth explaining

- **Recalculate only the months that changed.** Adding a mid-month batch to a monthly total is error-prone. The job finds the months in the new batch, re-sums their daily orders and leaves other months alone.
- **One daily table for both loads.** The first load and the incremental load write to the same daily orders, so a late correction to an old month is added to everything already sold that month.
- **Merge instead of append.** Delta `MERGE` on order, date, product and customer means that reprocessing an order updates it rather than counting it twice.
- **Process only the new batch.** Staging tables hold the current files, so the cleaning work depends on the batch size and not on the full history.
- **Keep bad customer IDs visible.** Non-numeric IDs become `999999` instead of being dropped, so the sales still count and the problem can be traced.

## Repository layout

```text
notebooks/
├── 1_setup/                  catalog, schemas, shared names, date dimension
├── 2_dimensional_modeling/   customers, products, prices
├── 3_fact_modeling/          first load, then incremental load
├── denormalized.sql          reporting view
└── Sales_BI_Insights         dashboard export (PDF)
images/                       dashboard picture used above
```

## Run it

You need a Databricks workspace with Unity Catalog, an S3 bucket, and the dataset linked above. The parent company's gold tables must already be loaded.

1. Change the S3 path at the top of each notebook to your own.
2. Run `setup_catalogs.py`, then the date dimension notebook.
3. Run the three notebooks in `2_dimensional_modeling`.
4. Run `1_full_load_fact` once, then `2_incremental_load_fact` for each new batch.
5. Run `denormalized.sql` to create the reporting view.

## Testing

The row counts above come from the original Databricks runs. After later fixes to the notebooks, all of them were run on local Spark and Delta Lake with a small sample. It included a late order and a correction for an earlier month, and both reached the right monthly total. That version has not been re-run on Databricks yet.

---

Built by **Henry Liao**, data and analytics engineer. More projects on my [GitHub profile](https://github.com/Liao993), and I write about data and AI engineering on [Medium](https://medium.com/@lhungen).
