from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime,timedelta
import csv
import json
import os
import time
import anthropic

default_args = {
    'owner' : 'niyati',
    'retries' : 1,
    'retry_delay' : timedelta(minutes=5)
}

dag = DAG(
    'customer_review_pipeline',
    default_args = default_args,
    description = "Analysis customer reviews using Claude AI",
    schedule = '@daily',
    start_date = datetime(2026,1,1),
    catchup = False
    
)

#Task 1 Read Reviews
def read_reviews():
    reviews = []
    with open('/usr/local/airflow/include/reviews.csv', 'r') as f:
        reader = csv.DictReader(f)
        for row in reader:
            reviews.append(row)
    print(f"Read {len(reviews)} reviews")
    return reviews

#Task 2 Analysis with Claude
def analyse_reviews():
    # read reviews first
    reviews = []
    with open('/usr/local/airflow/include/reviews.csv', 'r') as f:
        reader = csv.DictReader(f)
        for row in reader:
            reviews.append(row)

    client = anthropic.Anthropic(api_key=os.environ.get('ANTHROPIC_API_KEY'))
    results = []

    for review in reviews:
        print(f"Analysing review {review['id']} - {review['customer_name']}...")
        
        response = client.messages.create(
            model="claude-opus-4-5",
            max_tokens=200,
            messages=[
                {
                    "role": "user",
                    "content": f"""Analyse this review and respond ONLY with JSON.
No extra text. Just the JSON.

Review: {review['review']}

Respond with exactly this format:
{{
    "sentiment": "positive or negative or neutral",
    "category": "product quality or shipping or customer service or value for money",
    "summary": "one sentence summary"
}}"""
                }
            ]
        )

        raw = response.content[0].text
        raw = raw.replace("```json", "").replace("```", "").strip()
        analysis = json.loads(raw)

        results.append({
            'id': review['id'],
            'customer_name': review['customer_name'],
            'product': review['product'],
            'review': review['review'],
            'sentiment': analysis['sentiment'],
            'category': analysis['category'],
            'summary': analysis['summary']
        })

        time.sleep(0.5)

    # save results
    with open('/usr/local/airflow/include/results.csv', 'w', newline='') as f:
        fieldnames = ['id', 'customer_name', 'product', 'review',
                      'sentiment', 'category', 'summary']
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(results)

    print(f"Saved {len(results)} results")
    
    
# Task 3 - generate report
def generate_report():
    results = []
    with open('/usr/local/airflow/include/results.csv', 'r') as f:
        reader = csv.DictReader(f)
        for row in reader:
            results.append(row)

    total = len(results)
    sentiments = {}
    for r in results:
        s = r['sentiment']
        sentiments[s] = sentiments.get(s, 0) + 1

    print("=" * 50)
    print("PIPELINE REPORT")
    print("=" * 50)
    print(f"Total reviews processed: {total}")
    print("\nSentiment breakdown:")
    for sentiment, count in sentiments.items():
        percentage = round((count / total) * 100)
        print(f"  {sentiment}: {count} ({percentage}%)")

    print("\nNegative reviews to action:")
    for r in results:
        if r['sentiment'] == 'negative':
            print(f"  - {r['customer_name']} ({r['product']}): {r['summary']}")
    print("=" * 50)
    
    
# ---- connect tasks to DAG ----
task1 = PythonOperator(
    task_id='read_reviews',
    python_callable=read_reviews,
    dag=dag
)

task2 = PythonOperator(
    task_id='analyse_reviews',
    python_callable=analyse_reviews,
    dag=dag
)

task3 = PythonOperator(
    task_id='generate_report',
    python_callable=generate_report,
    dag=dag
)

# Order tasks
task1 >> task2 >> task3