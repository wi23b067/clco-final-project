import os
import uuid
from flask import Flask, render_template, request, jsonify
from azure.cosmos import CosmosClient
from azure.storage.queue import QueueClient

app = Flask(__name__)

# --- CONFIGURATION (Load from Environment) ---
COSMOS_URL = os.environ.get("COSMOS_URL")
COSMOS_KEY = os.environ.get("COSMOS_KEY")
DATABASE_NAME = "SentimentDB"
CONTAINER_NAME = "Reviews"

STORAGE_CONN_STR = os.environ.get("STORAGE_CONNECTION_STRING")
QUEUE_NAME = "review-queue"

# --- CLIENTS ---
# 1. Cosmos DB
cosmos_client = CosmosClient(COSMOS_URL, credential=COSMOS_KEY)
database = cosmos_client.get_database_client(DATABASE_NAME)
container = database.get_container_client(CONTAINER_NAME)

# 2. Storage Queue
queue_client = QueueClient.from_connection_string(STORAGE_CONN_STR, QUEUE_NAME)

@app.route("/")
def index():
    return render_template("index.html")

@app.route("/submit", methods=["POST"])
def submit():
    username = request.form.get("username")
    text = request.form.get("text")
    
    # Create a review item
    review_id = str(uuid.uuid4())
    review_item = {
        "id": review_id,
        "username": username,
        "text": text,
        "status": "Pending",  # Worker will change this
        "sentiment": "Unknown"
    }
    
    # 1. Save to Database
    container.create_item(body=review_item)
    
    # 2. Send ID to Queue (for the Worker to pick up)
    # Base64 encoding is handled by the library in newer versions, or plain text
    queue_client.send_message(review_id)
    
    return "", 204

@app.route("/reviews")
def get_reviews():
    # Fetch last 10 reviews
    query = "SELECT TOP 10 c.username, c.text, c.sentiment, c.status FROM c ORDER BY c._ts DESC"
    items = list(container.query_items(query=query, enable_cross_partition_query=True))
    
    # Generate HTML for the list
    html = ""
    for item in items:
        badge_color = "warning"
        if item['status'] == 'Processed':
            badge_color = "success" if item['sentiment'] == "positive" else "danger" if item['sentiment'] == "negative" else "secondary"
            
        html += f"""
        <div class="card mb-2">
            <div class="card-body py-2">
                <strong>{item['username']}</strong>: {item['text']}
                <span class="badge bg-{badge_color} float-end">{item['sentiment']}</span>
            </div>
        </div>
        """
    return html

if __name__ == "__main__":
    app.run(debug=True)