import { NextResponse } from 'next/server';
import { Pool } from 'pg';

const pool = new Pool({
  user: 'user',
  host: 'localhost',
  database: 'promptdb',
  password: 'password',
  port: 5432,
});

export async function GET(req: Request, { params }: { params: { id: string } }) {
  const jobId = params.id;
  
  try {
    const result = await pool.query('SELECT status, response FROM jobs WHERE id = $1', [jobId]);
    
    if (result.rows.length === 0) {
      return NextResponse.json({ job_id: jobId, status: 'pending', response: null });
    }
    
    const row = result.rows[0];
    return NextResponse.json({
      job_id: jobId,
      status: row.status,
      response: row.response
    });
  } catch (error) {
    console.error("Database error polling job:", error);
    return NextResponse.json({ job_id: jobId, status: 'pending', response: null });
  }
}
