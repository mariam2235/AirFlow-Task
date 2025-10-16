import psycopg2, time
for _ in range(3):
    try:
        conn = psycopg2.connect(host="postgres", port=5432, dbname="flights_project", user="admin", password="admin")
        cur = conn.cursor()
        cur.execute("SELECT count(*) FROM flights;")
        cnt = cur.fetchone()[0]
        print("rows in flights table:", cnt)
        cur.execute("SELECT flight_id, origin, destination, status FROM flights LIMIT 5;")
        for row in cur.fetchall():
            print(row)
        cur.close()
        conn.close()
        break
    except Exception as e:
        print('db not ready, retrying...', e)
        time.sleep(3)
