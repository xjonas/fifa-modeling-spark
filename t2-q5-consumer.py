from confluent_kafka import Consumer, KafkaError
import socket
import pyspark
from pyspark.sql.functions import col

# Kafka settings
# CHANGE HERE IF NEEDED
BROKER = 'localhost:9092'
GROUP_ID = 'analytics'
TOPIC = 'fifa_topic'

# Spark setup to be able to read player names from the CSV in an efficient way
spark = (
    pyspark.sql.SparkSession.builder
    .appName("Fifa")
    .master("local")
    .config("spark.driver.host", "127.0.0.1")
    .getOrCreate()
)

# Load player names from CSV, from the csv we can tell there are no duplicates or missing names
df_names = (
    spark.read.csv("players_22.csv", header=True, inferSchema=True)
    .select(col("short_name"))
)

# We create two lists: one with the original names and another with lowercase names for case-insensitive matching
names = [r["short_name"] for r in df_names.collect()]
names_lo = [n.lower() for n in names]

# Simple accumulator: name -> total likes, meaning we accumulate likes for each player name found in across all comments
total_likes = {}

# Function to create a Kafka consumer
def create_kafka_consumer(broker, group_id, topic):
    conf = {
        'bootstrap.servers': broker,
        'group.id': group_id,
        'auto.offset.reset': 'earliest',
        'client.id': socket.gethostname()
    }
    consumer = Consumer(conf)
    consumer.subscribe([topic])
    return consumer

# Display data from Kafka
def display_kafka_data():
    consumer = create_kafka_consumer(BROKER, GROUP_ID, TOPIC)    
    print("Listening to Kafka topic:", TOPIC)
    while True:
        msg = consumer.poll(timeout=1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            else:
                print.error(msg.error())
                break

        # Decode key and value from bytes to string
        key = msg.key().decode('utf-8')
        value = msg.value().decode('utf-8')

        # Comment text and like count
        comment_text = key
        like_count = int(value)
        lower_comment = comment_text.lower() # for case-insensitive matching

        # Display the comment
        print(f"Full comment: {comment_text} has {value} like(s)")

        # Simple check for each name: if found, accumulate likes
        matched = False
        for i in range(len(names_lo)):
            if names_lo[i] in lower_comment:
                name = names[i]
                total_likes[name] = total_likes.get(name, 0) + like_count
                matched = True
                print(f"Matched player {name} in comment, total likes now: {total_likes[name]}")

        # Display current leader if there was a match
        if matched and total_likes:
            leader_name = max(total_likes, key=total_likes.get)
            print(f" -> Current leader: {leader_name} has {total_likes[leader_name]} likes")

    consumer.close()

if __name__ == "__main__":
    # Streamlit app title
    print("Kafka Streamlit Consumer")
    display_kafka_data()
