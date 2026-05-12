# %%
print("Test to try the Jupyter extension in Visual Code studio")

# %%
import pandas as pd
from kafka import KafkaProducer
from time import sleep
import json

# %%
producer = KafkaProducer(bootstrap_servers=['PUBLIC_IP_EC2:9092'],
                         api_version=(3, 4, 1),
                         value_serializer=lambda v: json.dumps(v).encode("utf-8"))


# %%
df = pd.read_csv("indexProcessed.csv")
df.head()

# %%
while True : 
    dict_stock = df.sample(1).to_dict(orient="records")[0]
    # We use orient to have this kind of look like JSON structure
    # [0] so it's not in a list anymore
    producer.send("quickstart-events", value=dict_stock)
    producer.flush()
    sleep(10)

# %%
