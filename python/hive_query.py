from pyhive import hive

conn = hive.Connection(host="localhost", port=10000, username="vasan", database="sales_db")
cur = conn.cursor()
for table in ["gold_category_revenue", "gold_monthly_revenue", "gold_top_customers"]:
    cur.execute(f"SELECT * FROM {table}")
    print(table)
    for row in cur.fetchall():
        print("  ", row)
cur.close()
conn.close()
