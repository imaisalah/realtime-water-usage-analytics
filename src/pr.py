from kafka import KafkaProducer
import csv
import json
import time

# ===============================
# Kafka Producer
# ===============================
producer = KafkaProducer(
    bootstrap_servers=['localhost:9092'],
    value_serializer=lambda v: v.encode('utf-8')
)

# ===============================
# File
# ===============================
import os
csv_file = os.environ.get(
    "WATER_USAGE_CSV",
    os.path.join(os.path.dirname(__file__), "..", "data", "water_usage_numeric_timestamp.csv"),
)

# ===============================
# Topic
# ===============================
topic_name = "water_usage_raw"
# ===============================
# Streaming Config
# ===============================
BATCH_SIZE = 500       
SLEEP_TIME = 10        

# ===============================
# Send batches
# ===============================
try:
    with open(csv_file, mode='r', newline='', encoding='utf-8') as file:
        reader = csv.DictReader(file)

        fieldnames = reader.fieldnames
        batch = []

        for row in reader:

            line = ",".join(str(row[field]) for field in fieldnames)
            batch.append(line)

            # لو وصلنا لحجم الـ batch -> ابعتها
            if len(batch) == BATCH_SIZE:
                for record in batch:
                    producer.send(topic_name, record)

                producer.flush()   # تأكيد الإرسال قبل الـ sleep
                print(f"Sent batch of {BATCH_SIZE} records")

                batch.clear()
                time.sleep(SLEEP_TIME)

        # لو فيه باقي ريكوردز أقل من BATCH_SIZE في الآخر
        if batch:
            for record in batch:
                producer.send(topic_name, record)

            producer.flush()
            print(f"Sent last batch of {len(batch)} records")

    print("All data sent to Kafka in streaming mode!")

except KeyboardInterrupt:
    print("\nStopped by user (KeyboardInterrupt)")

finally:
    # تأكد إن مفيش أي رسائل معلّقة وبعدين قفل الـ producer
    try:
        producer.flush()
    except Exception:
        pass

    producer.close()
