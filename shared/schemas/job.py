from pydantic import BaseModel, Field
from typing import Optional
from datetime import datetime

class PromptRequest(BaseModel):
    idempotency_key: str = Field(description="Unique idempotency key from client")
    prompt: str = Field(min_length=1, description="The text prompt to process")
    tenant_id: str = Field(default="default_tenant", description="Tenant isolation ID")

class PromptJob(BaseModel):
    job_id: str
    idempotency_key: str
    prompt: str
    tenant_id: str
    status: str = "pending"
    response: Optional[str] = None
    created_at: Optional[datetime] = None
