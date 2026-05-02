import json
import logging
from typing import Optional, Tuple
import redis
import psycopg2
from sentence_transformers import SentenceTransformer
from psycopg2.extensions import register_adapter, AsIs
import numpy as np
import hashlib

# Adapt numpy array for pgvector
def addapt_numpy_array(numpy_array):
    return AsIs("'" + str(numpy_array.tolist()) + "'")

register_adapter(np.ndarray, addapt_numpy_array)

logger = logging.getLogger(__name__)

class SemanticCache:
    def __init__(self, redis_url: str, pg_conn_str: str):
        self.redis_client = redis.from_url(redis_url, decode_responses=True)
        self.pg_conn_str = pg_conn_str
        logger.info("Loading sentence transformer model (all-MiniLM-L6-v2)")
        self.model = SentenceTransformer('all-MiniLM-L6-v2')
        self.similarity_threshold = 0.95
        
    def _hash_prompt(self, prompt: str) -> str:
        return hashlib.sha256(prompt.strip().lower().encode('utf-8')).hexdigest()

    def get_cached_response(self, prompt: str) -> Tuple[bool, Optional[str], Optional[np.ndarray], str]:
        """
        Returns (is_hit, response, embedding, prompt_hash)
        """
        prompt_hash = self._hash_prompt(prompt)
        
        # 1. Check Layer 1: Redis Exact Match
        cached = self.redis_client.get(f"prompt_cache:{prompt_hash}")
        if cached:
            logger.info("Layer 1 Cache Hit (Redis Exact Match)")
            return True, cached, None, prompt_hash

        # Generate embedding for vector lookup
        embedding = self.model.encode(prompt)
        
        # 2. Check Layer 2: Postgres pgvector similarity search
        conn = psycopg2.connect(self.pg_conn_str)
        try:
            with conn.cursor() as cur:
                # pgvector cosine distance is <= (1 - threshold)
                distance_threshold = 1.0 - self.similarity_threshold
                
                cur.execute("""
                    SELECT response, embedding <=> %s AS distance
                    FROM prompt_cache
                    WHERE embedding <=> %s < %s
                    ORDER BY distance ASC
                    LIMIT 1
                """, (embedding, embedding, distance_threshold))
                
                result = cur.fetchone()
                if result:
                    logger.info(f"Layer 2 Cache Hit (Postgres Vector Match, dist={result[1]:.4f})")
                    # Also populate Layer 1 (Redis) to speed up future requests for this exact prompt
                    self.redis_client.setex(f"prompt_cache:{prompt_hash}", 86400, result[0])
                    return True, result[0], embedding, prompt_hash
                    
        except Exception as e:
            logger.error(f"Error reading from postgres vector cache: {e}")
        finally:
            conn.close()
            
        return False, None, embedding, prompt_hash

    def write_cache(self, prompt_hash: str, embedding: np.ndarray, response: str):
        """ Write new response to both Redis and Postgres caches """
        # Write to Redis (TTL 24 hours)
        self.redis_client.setex(f"prompt_cache:{prompt_hash}", 86400, response)
        
        # Write to Postgres Vector DB
        if embedding is not None:
            conn = psycopg2.connect(self.pg_conn_str)
            try:
                with conn.cursor() as cur:
                    cur.execute("""
                        INSERT INTO prompt_cache (prompt_hash, embedding, response)
                        VALUES (%s, %s, %s)
                        ON CONFLICT (prompt_hash) DO NOTHING
                    """, (prompt_hash, embedding, response))
                    conn.commit()
            except Exception as e:
                logger.error(f"Error writing to postgres vector cache: {e}")
            finally:
                conn.close()
