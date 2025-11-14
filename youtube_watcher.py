#!/usr/bin/env python3

import sys
import logging
import requests
from config import config
import json
from pprint import pformat
from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.serialization import StringSerializer
from confluent_kafka.schema_registry.avro import AvroSerializer


def fetch_playlist_items_page(google_api_key, youtube_playlist_id, page_token=None):
    response = requests.get("https://www.googleapis.com/youtube/v3/playlistItems", params={
        "key": google_api_key,
        "playlistId": youtube_playlist_id,
        "part": "contentDetails",
        "pageToken": page_token
    })

    payload = json.loads(response.text)
    
    logging.debug("GOT %s", payload)

    return payload

def fetch_videos_page(google_api_key, video_id, page_token=None):
    response = requests.get("https://www.googleapis.com/youtube/v3/videos", params={
        "key": google_api_key,
        "id": video_id,
        "part": "snippet, statistics",
        "pageToken": page_token
    })

    payload = json.loads(response.text)
    
    logging.debug("GOT %s", payload)

    return payload

def fetch_playlist_items(google_api_key, youtube_playlist_id, page_token=None):
    payload = fetch_playlist_items_page(google_api_key, youtube_playlist_id, page_token)

    yield from payload["items"]

    next_page_token = payload.get("nextPageToken")
    
    if next_page_token is not None:
        yield from fetch_playlist_items(google_api_key, youtube_playlist_id, next_page_token)

def fetch_videos(google_api_key, video_id, page_token=None):
    payload = fetch_videos_page(google_api_key, video_id, page_token)

    yield from payload["items"]

    next_page_token = payload.get("nextPageToken")
    
    if next_page_token is not None:
        yield from fetch_videos(google_api_key, video_id, next_page_token)

def summarize_video(video):
    return {
        "VIDEOID": video["id"],
        "TITLE": video["snippet"]["title"],
        "VIEWS": int(video["statistics"].get("viewCount", 0)),
        "LIKES": int(video["statistics"].get("likeCount", 0)),
        "COMMENTS": int(video["statistics"].get("commentCount", 0)),
    }

def on_delivery (err, record):
    pass

def main():
    logging.info("START")

    schema_registry_client = SchemaRegistryClient(config["schema_registry"])
    
    youtube_videos_value_schema_str = """{
      "type": "record",
      "name": "YoutubeVideo",
      "namespace": "com.example",
      "fields": [
        {"name": "VIDEOID", "type": "string"},
        {"name": "TITLE", "type": "string"},
        {"name": "VIEWS", "type": "int"},
        {"name": "COMMENTS", "type": "int"},
        {"name": "LIKES", "type": "int"}
      ]
    }"""

    kafka = config["kafka"] | {
        "key.serializer": StringSerializer('utf_8'),
        "value.serializer": AvroSerializer(
            schema_registry_client,
            youtube_videos_value_schema_str
        )
    }

    producer = SerializingProducer(kafka)

    google_api_key = config["google_api_key"]
    youtube_playlist_id = config["playlist_id"]
    

    for video_item in fetch_playlist_items(google_api_key, youtube_playlist_id):
        video_id = video_item["contentDetails"]["videoId"]
        for video in fetch_videos(google_api_key, video_id):
            logging.info("VIDEO: %s", pformat(summarize_video(video)))

            producer.produce(
                topic= "youtube_videos",
                key= video_id,
                value = summarize_video(video),
                on_delivery= on_delivery
            )

    producer.flush()

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO) 
    sys.exit(main())