import os
import time
import json
import base64
from azure.cosmos import CosmosClient
from azure.storage.queue import QueueClient
from azure.ai.textanalytics import TextAnalyticsClient
from azure.core.credentials import AzureKeyCredential

# --- CONFIGURATION ---
COSMOS_URL = os.environ.get("COSMOS_URL")
COSMOS_KEY = os.environ.get("COSMOS_KEY")
DATABASE_NAME = "SentimentDB"
CONTAINER_NAME = "Reviews"

STORAGE_CONN_STR = os.environ.get("STORAGE_CONNECTION_STRING")
QUEUE_NAME = "review-queue"

AI_ENDPOINT = os.environ.get("AI_ENDPOINT")
AI_KEY = os.environ.get("AI_KEY")

def main():
    print("Worker Started! Waiting for reviews...")
    
    # 1. Connect to Azure Services
    try:
        cosmos_client = CosmosClient(COSMOS_URL, credential=COSMOS_KEY)
        database = cosmos_client.get_database_client(DATABASE_NAME)
        container = database.get_container_client(CONTAINER_NAME)

        queue_client = QueueClient.from_connection_string(STORAGE_CONN_STR, QUEUE_NAME)
        
        ai_client = TextAnalyticsClient(endpoint=AI_ENDPOINT, credential=AzureKeyCredential(AI_KEY))
        print("Connected to Azure successfully.")
    except Exception as e:
        print(f"Failed to connect to Azure: {e}")
        return

    # 2. Loop forever, checking for messages
    while True:
        # Get messages (visibility_timeout=30 means we hide it from others for 30s while processing)
        messages = queue_client.receive_messages(messages_per_page=1, visibility_timeout=30)
        
        for msg in messages:
            try:
                review_id = msg.content
                print(f"Processing review ID: {review_id}")

                # A. Get the review from Cosmos DB
                # Note: partition_key is usually the same as ID in this simple setup
                item = container.read_item(item=review_id, partition_key=review_id)
                
                # B. Analyze Sentiment
                # (We send a list of 1 document)
                response = ai_client.analyze_sentiment(documents=[item['text']])[0]
                sentiment = response.sentiment # "positive", "negative", "neutral", "mixed"
                
                print(f" -> Text: '{item['text']}'")
                print(f" -> Sentiment: {sentiment}")

                # C. Update Cosmos DB
                item['sentiment'] = sentiment
                item['status'] = "Processed"
                container.upsert_item(item)

                # D. Delete message from Queue (Job done)
                queue_client.delete_message(msg)
                print(" -> Done!")
                
            except Exception as e:
                print(f"Error processing message: {e}")

        # Sleep briefly to save CPU
        time.sleep(2)

if __name__ == "__main__":
    main()