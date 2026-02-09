from google.cloud import pubsub_v1      # pip install google-cloud-pubsub  ##to install
import glob                             # for searching for json file 
import json
import os 
import csv
import time

# Search the current directory for the JSON file (including the service account key) 
# to set the GOOGLE_APPLICATION_CREDENTIALS environment variable.
files=glob.glob("*.json")
os.environ["GOOGLE_APPLICATION_CREDENTIALS"]=files[0];

# Set the project_id with your project ID
project_id="my-project-86008-485718";
topic_name = "labelReadings_preprocess";   # change it for your topic name if needed
CSV_FILE = "Labels.csv"

# create a publisher and get the topic path for the publisher
publisher = pubsub_v1.PublisherClient()
topic_path = publisher.topic_path(project_id, topic_name)
print(f"Published messages with ordering keys to {topic_path}.")

def to_int(x: str):
    if x is None:
        return None
    x = x.strip()
    if x == "":
        return None
    return int(float(x))

def to_float(x: str):
    if x is None:
        return None
    x = x.strip()
    if x == "":
        return None
    return float(x)

def main():
    print("Publishing to:", topic_path)

    with open(CSV_FILE, newline="") as f:
        reader = csv.DictReader(f)

        next_id = 1
        for row in reader:
            msg = {
                "ID": next_id,
                "time": to_int(row.get("time")),
                "profile_name": (row.get("profileName") or "").strip(),
                "temperature": to_float(row.get("temperature")),
                "humidity": to_float(row.get("humidity")),
                "pressure": to_float(row.get("pressure")),
            }

            data = json.dumps(msg).encode("utf-8")
            publisher.publish(topic_path, data=data).result(timeout=20)

            print("Published:", msg)
            next_id += 1
            #time.sleep(1) # 1-second delay between messages. Just for a better video recording.

if __name__ == "__main__":
    main()
 