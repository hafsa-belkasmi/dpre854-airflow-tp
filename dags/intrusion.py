from airflow.sdk import DAG
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.standard.operators.python import PythonOperator
import pandas as pd
from io import StringIO


def ip_to_int(ip):
    return int.from_bytes(map(int, ip.split(".")), "big")


def process_filter_ipv4(task_instance):
    data = task_instance.xcom_pull(key="return_value", task_ids="extract_dbip")
    df = pd.read_csv(
        StringIO(data),
        names=["ip_start_range", "ip_end_range", "country_code"]
    )

    df_filtered = df[
        df["ip_start_range"].str.match(
            r"[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}\.[0-9]{1,3}"
        )
    ]

    print(f"Before filter: {df.count()}, After filter: {df_filtered.count()}")
    return df_filtered.to_json()


def process_filter_remove_col(task_instance):
    data = task_instance.xcom_pull(key="return_value", task_ids="extract_pub_log")
    df = pd.read_csv(StringIO(data))

    df_filtered = df[
        [
            "Source_IP",
            "Destination_IP",
            "Port",
            "Request_Type",
            "Payload_Size",
            "User_Agent",
            "Status",
            "Intrusion",
        ]
    ]

    print(df_filtered.head())
    return df_filtered.to_json()


def process_convert_ipv4(task_instance):
    data = task_instance.xcom_pull(key="return_value", task_ids="filter_ipv4")
    df = pd.read_json(StringIO(data))

    df["ip_start_int"] = df["ip_start_range"].apply(ip_to_int)
    df["ip_end_int"] = df["ip_end_range"].apply(ip_to_int)

    print(df.head())
    return df.to_json()


def process_convert_ipv4_pub(task_instance):
    data = task_instance.xcom_pull(key="return_value", task_ids="filter_remove_col")
    df = pd.read_json(StringIO(data))

    df["source_ip_int"] = df["Source_IP"].apply(ip_to_int)

    print(df.head())
    return df.to_json()


def process_map_ip_country(task_instance):
    dbip_data = task_instance.xcom_pull(
        key="return_value",
        task_ids="convert_into_ipv4"
    )
    logs_data = task_instance.xcom_pull(
        key="return_value",
        task_ids="convert_into_ipv4_pub"
    )

    dbip = pd.read_json(StringIO(dbip_data))
    logs = pd.read_json(StringIO(logs_data))

    def find_country(ip_int):
        match = dbip[
            (dbip["ip_start_int"] <= ip_int)
            & (dbip["ip_end_int"] >= ip_int)
        ]

        if not match.empty:
            return match.iloc[0]["country_code"]

        return "UNKNOWN"

    logs["country_code"] = logs["source_ip_int"].apply(find_country)

    print(logs.head())
    return logs.to_json()


with DAG(dag_id="intrusion"):
    extract_dbip = HttpOperator(
        task_id="extract_dbip",
        method="GET",
        endpoint="dbip-country-lite-2026-01.csv",
        http_conn_id="httpdata_nginx_intrusion",
    )

    extract_pub_log = HttpOperator(
        task_id="extract_pub_log",
        method="GET",
        endpoint="public_network_logs.csv",
        http_conn_id="httpdata_nginx_intrusion",
    )

    filter_ipv4 = PythonOperator(
        task_id="filter_ipv4",
        python_callable=process_filter_ipv4,
    )

    convert_into_ipv4 = PythonOperator(
        task_id="convert_into_ipv4",
        python_callable=process_convert_ipv4,
    )

    filter_remove_col = PythonOperator(
        task_id="filter_remove_col",
        python_callable=process_filter_remove_col,
    )

    convert_into_ipv4_pub = PythonOperator(
        task_id="convert_into_ipv4_pub",
        python_callable=process_convert_ipv4_pub,
    )

    map_ip_country = PythonOperator(
        task_id="map_ip_country",
        python_callable=process_map_ip_country,
    )

    load = EmptyOperator(task_id="load")

    extract_dbip >> filter_ipv4 >> convert_into_ipv4
    extract_pub_log >> filter_remove_col >> convert_into_ipv4_pub
    [convert_into_ipv4, convert_into_ipv4_pub] >> map_ip_country >> load