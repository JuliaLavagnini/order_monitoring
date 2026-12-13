# Order monitoring pipeline

A near real-time pipeline that finds e-commerce orders where payment has gone through but nothing has shipped by the seller's deadline.

I replay the Olist Brazilian E-Commerce dataset as a stream of order events, inject duplicate, late and missing events on purpose, and test that the pipeline handles each of them. The stack is Python, Azure SQL, Azure Data Factory, Databricks and Delta Lake.

This is a work in progress. Results will go here once they come from real runs.

## Data

The source data is the [Olist Brazilian E-Commerce dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) from Kaggle, published by Olist. The `dataset/` folder holds the four files the pipeline uses: orders, order items, customers and payments. They are redistributed unchanged under the dataset's licence, CC BY-NC-SA 4.0, for non-commercial use. The other files in the original dataset are left out.