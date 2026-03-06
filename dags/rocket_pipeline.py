from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import requests
import os
import json
from requests.exceptions import RequestException

# -------------------- Configuration --------------------
API_URL = "https://ll.thespacedevs.com/2.0.0/launch/upcoming"

# Directories and files (inside the container)
DATA_DIR = "/opt/airflow/data"
JSON_FILE = os.path.join(DATA_DIR, "launches.json")
IMAGES_DIR = os.path.join(DATA_DIR, "images")

# -------------------- Python Functions --------------------
def fetch_launch_data():
    """
    Fetch upcoming launches from the API, save the full results to a JSON file,
    and also return the list for potential XCom usage (though we'll rely on the file).
    """
    # Ensure the data directory exists
    os.makedirs(DATA_DIR, exist_ok=True)

    try:
        print(f"Fetching data from {API_URL}")
        response = requests.get(API_URL, timeout=30)
        response.raise_for_status()  # Raise exception for 4xx/5xx responses
        data = response.json()

        # Extract the list of launches
        launches = data.get("results", [])
        print(f"Retrieved {len(launches)} launches.")

        # Save to JSON file
        with open(JSON_FILE, "w") as f:
            json.dump(launches, f, indent=4)
        print(f"Saved launch data to {JSON_FILE}")

        # Return the list (optional – could be used for XCom, but we'll use the file)
        return launches

    except RequestException as e:
        print(f"API request failed: {e}")
        raise  # Fail the task
    except json.JSONDecodeError as e:
        print(f"Failed to decode JSON response: {e}")
        raise
    except Exception as e:
        print(f"Unexpected error in fetch_launch_data: {e}")
        raise


def download_images(**context):
    """
    Read the launches from the JSON file (saved by fetch_launch_data) and
    download each launch's image (if available) to the images directory.
    """
    # Ensure the images directory exists
    os.makedirs(IMAGES_DIR, exist_ok=True)

    # Check if the JSON file exists
    if not os.path.exists(JSON_FILE):
        print(f"JSON file not found: {JSON_FILE}. Did fetch_launch_data run successfully?")
        return

    # Load launches from the file
    with open(JSON_FILE, "r") as f:
        launches = json.load(f)

    print(f"Loaded {len(launches)} launches from {JSON_FILE}")

    # Download each image
    for idx, launch in enumerate(launches, start=1):
        image_url = launch.get("image")
        if not image_url:
            print(f"Launch {idx}: No image URL, skipping.")
            continue

        # Extract a filename from the URL (handle query strings)
        # e.g., https://.../image.jpg?something -> image.jpg
        filename = image_url.split("/")[-1].split("?")[0]
        if not filename:
            filename = f"{launch.get('id', 'unknown')}.jpg"

        image_path = os.path.join(IMAGES_DIR, filename)

        try:
            print(f"Downloading {image_url} -> {image_path}")
            img_response = requests.get(image_url, timeout=15)
            img_response.raise_for_status()

            with open(image_path, "wb") as f:
                f.write(img_response.content)
            print(f"  Saved: {filename}")

        except RequestException as e:
            print(f"  Failed to download {image_url}: {e}")
            # Continue with next image – do not fail the whole task for one bad image
        except Exception as e:
            print(f"  Unexpected error for {image_url}: {e}")

    print("Image download process completed.")


# -------------------- DAG Definition --------------------
default_args = {
    "start_date": datetime(2024, 1, 1),
    # Optionally add retries
    "retries": 1,
}

dag = DAG(
    dag_id="rocket_launch_pipeline",
    schedule="0 6 * * 1,3,5",      # Monday, Wednesday, Friday at 06:00
    catchup=False,
    default_args=default_args,
    description="Fetch upcoming rocket launches and download images",
    tags=["rocket", "images"],
)

fetch_task = PythonOperator(
    task_id="fetch_launch_data",
    python_callable=fetch_launch_data,
    dag=dag,
)

download_task = PythonOperator(
    task_id="download_images",
    python_callable=download_images,
    dag=dag,
)

fetch_task >> download_task