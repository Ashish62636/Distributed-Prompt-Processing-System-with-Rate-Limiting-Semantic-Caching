# Distributed Prompt Processing System

A hybrid full-stack system designed for horizontal scalability, high-throughput LLM prompt processing, and distributed machine learning inference.

## Architecture

This project is separated into robust, specialized components:

- **`infrastructure/`**: The backbone. Powered by Docker Compose. Includes Redpanda (Kafka compatible), Redis (Rate limiting and L1 exact-match cache), and PostgreSQL with `pgvector` (L2 semantic cache and persistent job state).
- **`gateway-frontend/`**: The Next.js 14 (App Router) API Gateway and Dashboard. Implements non-blocking async REST endpoints that push messages directly to Redpanda, decoupling API clients from LLM latency. Features a stunning glassmorphic UI.
- **`workers/`**: The python intelligent processors. Subscribes to Redpanda `prompt-requests`, enforces token-bucket rate limits distributed across Redis, parses semantics using MiniLM embeddings, queries pgvector for similar past prompts within a 0.95 cosine similarity threshold, and falls back to a Pluggable (Mocked) LLM provider if no cache hit occurs.
- **`shared/`**: Contains shared schemas (like Pydantic models) to ensure TypeScript and Python agree on message payloads.

## Tech Stack

- **Frontend & API Gateway**: Next.js 14, TypeScript, Tailwind CSS, Lucide React, KafkaJS, `pg` driver.
- **Queue**: Redpanda
- **Cache + Rate Limit**: Redis
- **Database**: PostgreSQL (with `pgvector` extension)
- **Workers**: Python 3.10+, `aiokafka`, `sentence-transformers`, `redis`, `psycopg2`, AsyncIO.

## Running Locally

1. **Start the Infrastructure**
   ```bash
   cd infrastructure
   docker-compose up -d
   ```
   *This spins up Redpanda, Redis, and Postgres, and automatically initializes the SQL schemas via `init.sql`.*

2. **Start the Python Workers**
   ```bash
   cd workers
   python -m venv venv
   source venv/bin/activate  # Or `venv\Scripts\activate` on Windows
   pip install -r requirements.txt
   python worker.py
   ```

3. **Start the Next.js UI & Gateway**
   ```bash
   cd gateway-frontend
   npm run dev
   ```

4. **Test the System**
   Open [http://localhost:3000](http://localhost:3000) to view the Glassmorphic Dashboard. Submit a prompt. You will see it flow from Next.js -> Redpanda -> Python Worker -> PostgreSQL -> Next.js Polling UI in real-time.
