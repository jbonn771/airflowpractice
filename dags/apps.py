from datetime import datetime, time, timedelta
from airflow import DAG
import requests
import pandas as pd
import logging
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.models import Variable

# ----------------------------
# Twitter (X) Recent Search ETL
# ----------------------------

TWITTER_SEARCH_URL = "https://api.twitter.com/2/tweets/search/recent"

def get_tweets_data(query: str = "data science", num_tweets: int = 50, **_):
    """
    Fetch recent tweets via Twitter (X) API v2 Recent Search.
    Requires Airflow Variable: TWITTER_BEARER_TOKEN
    Pushes a list of tweet dicts to XCom under key 'tweets_data'.
    """
    log = logging.getLogger("airflow.task")
    bearer = Variable.get("TWITTER_BEARER_TOKEN", default_var=None)
    if not bearer:
        # Fail early with a clear error so you notice in task logs/XCom
        from airflow.operators.python import get_current_context
        ctx = get_current_context()
        ctx["ti"].xcom_push(key="tweets_data", value=[])
        raise ValueError("Airflow Variable 'TWITTER_BEARER_TOKEN' is not set.")

    headers = {
        "Authorization": f"Bearer {bearer}",
        "Accept": "application/json",
    }

    params = {
        "query": query,
        # request common fields in one go
        "tweet.fields": "id,text,author_id,created_at,public_metrics,lang",
        "expansions": "author_id",
        "user.fields": "id,username,name",
        "max_results": 100,  # API max per page
    }

    tweets, seen = [], set()
    next_token = None
    rate_limit_hits = 0
    RATE_LIMIT_HITS_MAX = 5

    try:
        while len(tweets) < num_tweets:
            if next_token:
                params["next_token"] = next_token
            else:
                params.pop("next_token", None)

            resp = requests.get(TWITTER_SEARCH_URL, headers=headers, params=params, timeout=20)
            sc = resp.status_code

            if sc == 429:
                rate_limit_hits += 1
                reset_hdr = resp.headers.get("x-rate-limit-reset")
                if reset_hdr:
                    try:
                        wait = max(0, int(reset_hdr) - int(time.time()))
                        wait = min(wait, 300)
                    except Exception:
                        wait = 60
                else:
                    wait = 60
                log.warning("Twitter rate limited (429). Collected=%d, hits=%d. Sleeping %ds before retry.",
                            len(tweets), rate_limit_hits, wait)
                if rate_limit_hits > RATE_LIMIT_HITS_MAX:
                    log.error("Exceeded max rate-limit retries (%d). Stopping early.", RATE_LIMIT_HITS_MAX)
                    break
                time.sleep(wait)
                continue

            if sc != 200:
                body_preview = resp.text[:300].replace("\n", " ")
                log.error("Twitter API error %d: %s", sc, body_preview)
                # Don't crash the task if there's an error; just push what we have
                break

            data = resp.json()
            includes = data.get("includes", {})
            users = {u["id"]: u for u in includes.get("users", [])}

            added_this_page = 0

            for t in data.get("data", []):
                tid = t.get("id")
                if not tid or tid in seen:
                    continue
                seen.add(tid)

                metrics = t.get("public_metrics", {}) or {}
                author_obj = users.get(t.get("author_id") or "", {})
                tweets.append({
                    "tweet_id": tid,
                    "text": t.get("text"),
                    "author_id": t.get("author_id"),
                    "author_username": author_obj.get("username"),
                    "author_name": author_obj.get("name"),
                    "created_at": t.get("created_at"),
                    "like_count": metrics.get("like_count"),
                    "retweet_count": metrics.get("retweet_count"),
                    "reply_count": metrics.get("reply_count"),
                    "quote_count": metrics.get("quote_count"),
                    "lang": t.get("lang"),
                })
                added_this_page += 1
                if len(tweets) >= num_tweets:
                    break

            log.info("Fetched page: status=200, tweets_added=%d, total_collected=%d",
                     added_this_page, len(tweets))

            next_token = (data.get("meta") or {}).get("next_token")
            if not next_token:
                break

    except Exception:
       
        pass

    
    df = pd.DataFrame(tweets)
    if not df.empty:
        df.drop_duplicates(subset=["tweet_id"], inplace=True)
        tweets = df.to_dict("records")

    from airflow.operators.python import get_current_context
    ctx = get_current_context()
    ctx["ti"].xcom_push(key="tweets_data", value=tweets)
    ctx['ti'].xcom_push(key="fetch_status", value={
        "total_fetched": len(tweets),
        "rate_limit_hits": rate_limit_hits,
    })
    log.info("Pushed tweets_data: %d rows; rate_limit_hits=%d", len(tweets), rate_limit_hits)


# Take data stored in XCom and insert into Postgres
def insert_tweets_to_postgres(**_):
    from airflow.operators.python import get_current_context
    ctx = get_current_context()
    data = ctx["ti"].xcom_pull(key="tweets_data", task_ids="fetch_tweets") or []
    if not data:
        return

    hook = PostgresHook(postgres_conn_id="book_connection")  
    insert_sql = """
        INSERT INTO tweets (
            tweet_id, text, author_id, author_username, author_name,
            created_at, like_count, retweet_count, reply_count, quote_count, lang
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (tweet_id) DO NOTHING;
    """
    with hook.get_conn() as conn, conn.cursor() as cur:
        for r in data:
            cur.execute(
                insert_sql,
                (
                    r.get("tweet_id"),
                    r.get("text"),
                    r.get("author_id"),
                    r.get("author_username"),
                    r.get("author_name"),
                    r.get("created_at"),
                    r.get("like_count"),
                    r.get("retweet_count"),
                    r.get("reply_count"),
                    r.get("quote_count"),
                    r.get("lang"),
                ),
            )
        conn.commit()



# DAG Definition and Database formatting. 


default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="fetch_and_store_tweets",
    default_args=default_args,
    schedule="@daily",  # or schedule_interval="@daily" if you prefer
    catchup=False,
    description="Fetch tweets from Twitter API and store in PostgreSQL",
    max_active_runs=1,
) as dag:

    create_table_pg = PostgresOperator(
        task_id="create_table_pg",
        postgres_conn_id="book_connection",  # your existing Postgres connection
        sql="""
        CREATE TABLE IF NOT EXISTS tweets (
            id SERIAL PRIMARY KEY,
            tweet_id VARCHAR(64) UNIQUE NOT NULL,
            text TEXT,
            author_id VARCHAR(64),
            author_username VARCHAR(64),
            author_name VARCHAR(128),
            created_at TIMESTAMPTZ,
            like_count INT,
            retweet_count INT,
            reply_count INT,
            quote_count INT,
            lang VARCHAR(10)
        );
        """,
    )

    fetch_tweets = PythonOperator(
        task_id="fetch_tweets",
        python_callable=get_tweets_data,  # <-- make sure this function is defined above
        op_kwargs={"query": "data science", "num_tweets": 50},
    )

    insert_tweets = PythonOperator(
        task_id="insert_tweets",
        python_callable=insert_tweets_to_postgres,  # <-- defined above
    )

    create_table_pg >> fetch_tweets >> insert_tweets
