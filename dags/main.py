from airflow import DAG
from airflow.models import Variable
import pendulum
from datetime import datetime, timedelta
from api.video_stats import get_playlist_id, get_video_id, extract_video_data, save_to_json

# Fuseau horaire local
local_tz = pendulum.timezone("Europe/Paris")

# Arguments par défaut appliqués à toutes les tâches du DAG
default_args = {
    "owner": "dataengineers",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "email": "data@engineers.com",  # à adapter
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "start_date": datetime(2025, 1, 1, tzinfo=local_tz),
    # "end_date": datetime(2030, 12, 31, tzinfo=local_tz),
}


with DAG(
    dag_id="produce_json",
    default_args=default_args,
    description="DAG to produce json file with raw data",
    schedule="0 14 * * *",
    catchup=False
) as dag:

    channel_handle = Variable.get("CHANNEL_HANDLE")

    playlist_id = get_playlist_id(channel_handle)
    video_ids = get_video_id(playlist_id)
    extracted_data = extract_video_data(video_ids)
    save_to_json_task = save_to_json(extracted_data)