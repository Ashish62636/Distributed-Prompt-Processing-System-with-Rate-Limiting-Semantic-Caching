import asyncio
import json
import logging
from aiokafka import AIOKafkaConsumer
import psycopg2
import time

from cache import SemanticCache
from rate_limiter import RateLimiter
from llm_client import LLMClient
from prometheus_client import start_http_server, Counter, Histogram

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger("worker")

# Prometheus Metrics
PROCESSED_MESSAGES = Counter('processed_messages_total', 'Total processed messages', ['status'])
CACHE_HITS = Counter('cache_hits_total', 'Total cache hits')
LLM_LATENCY = Histogram('llm_latency_seconds', 'Latency of LLM calls')
RATE_LIMIT_ERRORS = Counter('rate_limit_errors_total', 'Total rate limit errors')

KAFKA_BROKER = "localhost:19092"
REDIS_URL = "redis://localhost:6379/0"
PG_CONN_STR = "host=localhost dbname=promptdb user=user password=password"
TOPIC = "prompt-requests"

cache = SemanticCache(REDIS_URL, PG_CONN_STR)
rate_limiter = RateLimiter(REDIS_URL)
llm_client = LLMClient(provider="gemini")

def update_db_job_status(job_id: str, status: str, response: str = None):
    conn = psycopg2.connect(PG_CONN_STR)
    try:
        with conn.cursor() as cur:
            if response is None:
                cur.execute("UPDATE jobs SET status = %s, updated_at = CURRENT_TIMESTAMP WHERE id = %s", (status, job_id))
            else:
                cur.execute("UPDATE jobs SET status = %s, response = %s, updated_at = CURRENT_TIMESTAMP WHERE id = %s", (status, response, job_id))
            conn.commit()
    except Exception as e:
        logger.error(f"Failed to update job {job_id} in DB: {e}")
    finally:
        conn.close()

async def process_message(msg_value: dict):
    job_id = msg_value['job_id']
    prompt = msg_value['prompt']
    
    update_db_job_status(job_id, 'processing')
    
    # 1. Check Semantic Cache
    logger.info(f"[{job_id}] Checking semantic cache...")
    is_hit, cached_response, embedding, prompt_hash = cache.get_cached_response(prompt)
    
    if is_hit:
        logger.info(f"[{job_id}] Cache HIT. Using cached response.")
        CACHE_HITS.inc()
        update_db_job_status(job_id, 'completed', cached_response)
        PROCESSED_MESSAGES.labels(status='success_cache').inc()
        return
        
    # 2. Rate Limiting (Token Bucket)
    while not rate_limiter.acquire():
        logger.warning(f"[{job_id}] Rate limited, backing off...")
        RATE_LIMIT_ERRORS.inc()
        await asyncio.sleep(0.5)

    # 3. Call LLM
    try:
        logger.info(f"[{job_id}] Calling LLM...")
        start_time = time.time()
        llm_response = await llm_client.generate_response(prompt)
        LLM_LATENCY.observe(time.time() - start_time)
        
        # 4. Write to Cache and DB
        logger.info(f"[{job_id}] LLM succeeded. Updating cache and DB.")
        cache.write_cache(prompt_hash, embedding, llm_response)
        update_db_job_status(job_id, 'completed', llm_response)
        PROCESSED_MESSAGES.labels(status='success_llm').inc()
        
    except Exception as e:
        logger.error(f"[{job_id}] Worker failed: {e}")
        update_db_job_status(job_id, 'failed', str(e))
        PROCESSED_MESSAGES.labels(status='failed').inc()

async def consume():
    consumer = AIOKafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        group_id="workers-group",
        enable_auto_commit=False,
        auto_offset_reset="earliest"
    )
    
    # Wait until Kafka is ready
    while True:
        try:
            await consumer.start()
            logger.info("Connected to Kafka")
            break
        except Exception as e:
            logger.warning(f"Kafka not ready, waiting... ({e})")
            await asyncio.sleep(2)

    try:
        async for msg in consumer:
            payload = json.loads(msg.value.decode('utf-8'))
            logger.info(f"Received job {payload.get('job_id')}")
            
            try:
                await process_message(payload)
                await consumer.commit()
                logger.info(f"Job {payload.get('job_id')} committed.")
            except Exception as e:
                logger.error(f"Error processing message: {e}")
    finally:
        await consumer.stop()

if __name__ == "__main__":
    logger.info("Starting Prometheus metrics server on port 8000...")
    start_http_server(8000)
    asyncio.run(consume())
