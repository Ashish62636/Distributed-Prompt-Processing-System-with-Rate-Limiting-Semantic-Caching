import { NextResponse } from 'next/server';
import { Kafka } from 'kafkajs';
import { v4 as uuidv4 } from 'uuid';
import { Pool } from 'pg';

const pool = new Pool({
  user: 'user',
  host: 'localhost',
  database: 'promptdb',
  password: 'password',
  port: 5432,
});

const kafka = new Kafka({
  clientId: 'gateway-frontend',
  brokers: ['localhost:19092']
});

const producer = kafka.producer();

export async function POST(req: Request) {
  try {
    const body = await req.json();
    const { prompt, idempotency_key, tenant_id = "default" } = body;

    if (!prompt) {
      return NextResponse.json({ error: "Prompt is required" }, { status: 400 });
    }

    const idempKey = idempotency_key || uuidv4();
    const jobId = uuidv4();

    const messagePayload = {
      job_id: jobId,
      idempotency_key: idempKey,
      prompt,
      tenant_id,
      timestamp: new Date().toISOString()
    };

    await producer.connect();
    await producer.send({
      topic: 'prompt-requests',
      messages: [
        { 
          key: tenant_id, // Partition by tenant_id for ordering
          value: JSON.stringify(messagePayload) 
        },
      ],
    });
    
    await pool.query(
      'INSERT INTO jobs (id, idempotency_key, prompt, status) VALUES ($1, $2, $3, $4) ON CONFLICT (idempotency_key) DO NOTHING',
      [jobId, idempKey, prompt, 'pending']
    );

    return NextResponse.json({ 
      accepted: true, 
      job_id: jobId,
      idempotency_key: idempKey
    }, { status: 202 });

  } catch (error) {
    console.error("Failed to enqueue prompt:", error);
    return NextResponse.json({ error: "Internal Server Error" }, { status: 500 });
  } finally {
    await producer.disconnect();
  }
}
