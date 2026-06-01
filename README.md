# Automated AI Data Pipeline

A production-ready automated data pipeline built with Apache Airflow 
and Claude AI that analyses customer reviews on a daily schedule.

## What this does
- Reads customer reviews from a CSV file automatically every day
- Sends each review to Claude AI for analysis
- Extracts sentiment, category and summary for each review
- Generates a business report with actionable insights
- Runs automatically at midnight daily — no manual work needed

## Tech stack
- Python
- Apache Airflow (via Astronomer Astro CLI)
- Anthropic Claude API
- Docker
- CSV processing

## Pipeline architecture
Read reviews CSV → Analyse with Claude AI → Generate report
Task 1              Task 2                 Task 3

## DAG schedule
Runs daily at midnight automatically.
Can be triggered manually from the Airflow UI.

## How to run locally
Install Astro CLI and Docker Desktop first.

Then:
astro dev start

Open Airflow at http://localhost:8080
Trigger the customer_review_pipeline DAG.

## Sample report output
Total reviews processed: 10

Sentiment breakdown:
  positive: 5 (50%)
  negative: 3 (30%)
  neutral: 2 (20%)

Negative reviews to action:
  - Sarah Jones (Headphones): Product broke after 2 days
  - James Wilson (Charger): Stopped working after one week
  - Robert Taylor (Mouse): Wrong item delivered

## What I learned
- How to build and schedule DAGs in Apache Airflow
- How to run Airflow locally using Astronomer Astro CLI
- How to integrate Claude AI into automated pipelines
- How to structure production-ready data pipelines