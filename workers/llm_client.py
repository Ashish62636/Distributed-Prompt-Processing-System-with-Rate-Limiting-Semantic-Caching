import asyncio
import logging
import random
import os
from openai import AsyncOpenAI
import google.generativeai as genai
from dotenv import load_dotenv

logger = logging.getLogger(__name__)

load_dotenv()

class LLMClient:
    def __init__(self, provider: str = "openai", api_key: str = None):
        self.provider = provider
        if self.provider == "openai":
            self.api_key = api_key or os.getenv("OPENAI_API_KEY")
            if not self.api_key:
                raise ValueError("OPENAI_API_KEY environment variable is not set!")
            self.client = AsyncOpenAI(api_key=self.api_key)
        elif self.provider == "gemini":
            self.api_key = api_key or os.getenv("Gemini_API_Key")
            if not self.api_key:
                raise ValueError("Gemini_API_Key environment variable is not set!")
            genai.configure(api_key=self.api_key)
            self.model = genai.GenerativeModel('gemini-2.5-flash')

    async def generate_response(self, prompt: str) -> str:
        """
        Simulates an LLM API call with random delays and potential mock rate limits.
        """
        if self.provider == "mock":
            logger.info(f"Mocking LLM call for prompt: '{prompt[:20]}...'")
            # Simulate network/processing delay (1s to 3s)
            delay = random.uniform(1.0, 3.0)
            await asyncio.sleep(delay)
            
            # Simulate 429 Rate Limit randomly (5% chance)
            if random.random() < 0.05:
                raise Exception("429 Too Many Requests (Mock)")
                
            return f"[[Mock Response]] Processed prompt: {prompt}"
        elif self.provider == "openai":
            try:
                logger.info(f"Calling OpenAI for prompt: '{prompt[:20]}...'")
                response = await self.client.chat.completions.create(
                    model="gpt-4o-mini",
                    messages=[{"role": "user", "content": prompt}],
                    max_tokens=300
                )
                return response.choices[0].message.content
            except Exception as e:
                logger.error(f"OpenAI API Error: {e}")
                raise e
        elif self.provider == "gemini":
            try:
                logger.info(f"Calling Gemini for prompt: '{prompt[:20]}...'")
                response = await self.model.generate_content_async(
                    prompt,
                    generation_config=genai.types.GenerationConfig(
                        max_output_tokens=300,
                    )
                )
                return response.text
            except Exception as e:
                logger.error(f"Gemini API Error: {e}")
                raise e
        else:
            raise ValueError(f"Unknown LLM provider: {self.provider}")
