# PySpark Sales ETL

Batch ETL pipeline that cleans raw sales data, removes duplicates, handles nulls and builds daily sales aggregates using PySpark.

## What it does
- Reads raw CSV sales records
- Cleans types, trims strings, drops invalid/duplicate rows
- Calculates revenue and daily/category aggregates
- Writes partitioned Parquet output

## Run
```bash
pip install pyspark pytest
python src/etl.py --input data/sales.csv --output output/daily_sales
pytest
```

## Skills shown
PySpark DataFrames, transformations, aggregations, window functions, data cleansing, Parquet partitioning.
