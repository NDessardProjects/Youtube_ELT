import requests
import json
import os
from datetime import date
from pathlib import Path

from airflow.decorators import task
from airflow.models import Variable


# Configuration
API_KEY = Variable.get("API_KEY")
BASE_URL = Variable.get("BASE_URL")
CHANNEL_HANDLE = Variable.get("CHANNEL_HANDLE")

MAX_RESULT = 50


# Storage configuration
STORAGE_PATH = Path(Variable.get("STORAGE_PATH"))
STORAGE_PATH.mkdir(parents=True, exist_ok=True)

FILE_PATH = STORAGE_PATH / f"YT_data_{date.today()}.json"


def api_request(endpoint, params):

    url = f"{BASE_URL}/{endpoint}"

    params = {**params, "key": API_KEY}

    response = requests.get(
        url,
        params=params,
        timeout=30
    )

    response.raise_for_status()

    return response.json()



def batch_list(items, batch_size):

    for i in range(0, len(items), batch_size):
        yield items[i:i + batch_size]


@task
def get_playlist_id(channel_handle):

    params = {
        "part": "contentDetails",
        "forHandle": channel_handle
    }

    data = api_request("channels", params)

    items = data.get("items", [])

    if not items:
        raise ValueError(
            f"Channel not found: {channel_handle}"
        )

    return items[0]["contentDetails"]["relatedPlaylists"]["uploads"]

@task
def get_video_id(playlist_id):

    video_ids = []

    params = {
        "part": "contentDetails",
        "maxResults": MAX_RESULT,
        "playlistId": playlist_id
    }

    while True:

        data = api_request("playlistItems", params)

        for item in data.get("items", []):
            video_ids.append(
                item["contentDetails"]["videoId"]
            )

        page_token = data.get("nextPageToken")

        if not page_token:
            break

        params["pageToken"] = page_token

    return video_ids

@task
def extract_video_data(video_ids):

    extracted_data = []

    for batch in batch_list(video_ids, MAX_RESULT):

        params = {
            "part": "contentDetails,snippet,statistics",
            "id": ",".join(batch)
        }

        data = api_request("videos", params)

        for item in data.get("items", []):

            snippet = item["snippet"]
            content_details = item["contentDetails"]
            statistics = item["statistics"]

            video_data = {
                "video_id": item["id"],
                "title": snippet["title"],
                "publishedAt": snippet["publishedAt"],
                "duration": content_details["duration"],
                "viewCount": statistics.get("viewCount"),
                "likeCount": statistics.get("likeCount"),
                "commentCount": statistics.get("commentCount")
            }

            extracted_data.append(video_data)

    return extracted_data

@task
def save_to_json(data):

    file_path = STORAGE_PATH / f"YT_data_{date.today()}.json"

    with file_path.open("w", encoding="utf-8") as file:
        json.dump(data, file, indent=4, ensure_ascii=False)

    return str(file_path)

if __name__ == "__main__":

    playlist_id = get_playlist_id(CHANNEL_HANDLE)
    video_ids = get_video_id(playlist_id)
    video_data = extract_video_data(video_ids)
    save_to_json(video_data)

