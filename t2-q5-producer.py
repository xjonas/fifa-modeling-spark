import socket
from confluent_kafka import Producer, KafkaError
import os
import time 
from googleapiclient.discovery import build
import json

# Kafka settings

# CHANGE HERE IF NEEDED
BROKER = 'localhost:9092'  # Change this to your Kafka broker address
TOPIC = 'fifa_topic'  # Replace with your Kafka topic
os.environ["GOOGLE_APPLICATION_CREDENTIALS"]="cmu-class.json" # Path to your Google Cloud credentials JSON file
youtube = build('youtube', 'v3')

# Function to fetch recent yt videos with by using the search keywords [fifa world cup, soccer, football, fifa] and return the video ids
def get_videos():
    request = youtube.search().list(
        part='snippet',
        q='fifa world cup | soccer | football | fifa', # search keywords, see [5] in README
        type='video',
        maxResults=10,
        order='date'
    )
    response = request.execute()
    video_ids = [item['id']['videoId'] for item in response['items']]
    return video_ids

# Function to fetch comments for a given video ID
def get_comments(video_id):
    request = youtube.commentThreads().list(
        part='snippet',
        videoId=video_id,
        textFormat='plainText',
        maxResults=100, # get max number of comments per video
        order='relevance' # relevance because we want the most liked comments
    )
    response = request.execute()
    comments = []
    for item in response['items']:
        print(item)
        comment = item['snippet']['topLevelComment']['snippet']
        comment_data = {
            'author': comment['authorDisplayName'],
            'text': comment['textDisplay'],
            'like_count': comment['likeCount'],
            'published_at': comment['publishedAt'],
        }
        comments.append(comment_data)
    return comments

# Function to create a Kafka producer
def create_kafka_producer(broker):
    conf = {
        'bootstrap.servers': broker,
        'client.id': socket.gethostname()
    }
    producer = Producer(conf)
    return producer

def stream_youtube_comments(video_id):
    producer = create_kafka_producer(BROKER)
    comments = get_comments(video_id)
    for comment in comments:
        # Send new comment to Kafka
        key_str = str(comment['text'])
        producer.produce(TOPIC, key=key_str, value=str(comment['like_count']))
        producer.flush()

if __name__ == "__main__":
    print("Starting YouTube streaming to Kafka")
    # Stream comments for each video ID fetched
    for video_id in get_videos():
        print(
            f"Streaming comments for video ID: {video_id}"
        )
        stream_youtube_comments(video_id)
        time.sleep(30) # Stream the comments of a new video every 30 seconds
