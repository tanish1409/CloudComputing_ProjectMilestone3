from google.cloud import pubsub_v1      # pip install google-cloud-pubsub  ##to install
import glob                             # for searching for json file 
import json
import os
import mysql.connector
import time

MYSQL_HOST = "34.130.38.139"
MYSQL_USER = "usr"
MYSQL_PASSWORD = "sofe4630u"
MYSQL_DB = "Readings"
TABLE = "LabelReadings"

# Search the current directory for the JSON file (including the service account key) 
# to set the GOOGLE_APPLICATION_CREDENTIALS environment variable.
files=glob.glob("*.json")
os.environ["GOOGLE_APPLICATION_CREDENTIALS"]=files[0]; 


def main():
    conn = mysql.connector.connect(
        host=MYSQL_HOST,
        user=MYSQL_USER,
        password=MYSQL_PASSWORD,
        database=MYSQL_DB,
    )
    cur = conn.cursor(dictionary=True)

    cur.execute(f"SELECT ID FROM {TABLE} ORDER BY ID ASC;")
    ids = [r["ID"] for r in cur.fetchall()]

    print("Total IDs:", len(ids))

    for i in ids:
        cur.execute(f"SELECT * FROM {TABLE} WHERE ID = %s;", (i,))
        row = cur.fetchone()
        if row:
            print(row)
        time.sleep(0.1)  # optional pause so output is readable

    cur.close()
    conn.close()

if __name__ == "__main__":
    main()