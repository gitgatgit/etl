import duckdb
import requests
import json
import time
from datetime import datetime
import os
import random

class GrokCollector:
    """Collects Grok API responses as streaming data"""
    
    def __init__(self, db_path='data/pipeline.db', api_key=None, interval=30):
        self.db_path = db_path
        self.api_key = api_key or os.getenv('XAI_API_KEY')
        self.interval = interval  # seconds between requests
        self.con = None
        self.setup_database()
        
        # Sample prompts to generate diverse data
        self.prompts = [
            "What's happening on X right now?",
            "Summarize the latest tech news",
            "What are the trending topics today?",
            "Give me a brief update on AI developments",
            "What's the current sentiment on X about {topic}?",
            "Explain {concept} in simple terms",
            "What are people saying about {company} today?",
            "What's the latest news about {topic}?",
            "Compare {topic1} and {topic2}",
            "What's your take on {topic}?",
        ]
        
        self.topics = ["AI", "SpaceX", "Tesla", "cryptocurrency", "tech stocks", 
                       "climate change", "renewable energy", "quantum computing"]
        self.concepts = ["machine learning", "blockchain", "neural networks", 
                        "transformer models", "reinforcement learning"]
        self.companies = ["OpenAI", "Anthropic", "Google", "Microsoft", "Apple", "Meta"]
    
    def setup_database(self):
        """Initialize DuckDB with Grok-specific schema"""
        self.con = duckdb.connect(self.db_path)
        
        self.con.execute("""
            CREATE TABLE IF NOT EXISTS raw_grok_responses (
                id VARCHAR PRIMARY KEY,
                prompt TEXT,
                response TEXT,
                model VARCHAR,
                tokens_used INTEGER,
                prompt_tokens INTEGER,
                completion_tokens INTEGER,
                has_search BOOLEAN,
                timestamp TIMESTAMP,
                raw_data JSON,
                inserted_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        """)
        
        print(f"✅ Database initialized at {self.db_path}")
    
    def generate_prompt(self):
        """Generate a varied prompt"""
        template = random.choice(self.prompts)
        
        if "{topic}" in template and "{topic1}" not in template:
            return template.format(topic=random.choice(self.topics))
        elif "{topic1}" in template:
            topics = random.sample(self.topics, 2)
            return template.format(topic1=topics[0], topic2=topics[1])
        elif "{concept}" in template:
            return template.format(concept=random.choice(self.concepts))
        elif "{company}" in template:
            return template.format(company=random.choice(self.companies))
        else:
            return template
    
    def call_grok_api(self, prompt, use_search=True):
        """Make API call to Grok"""
        headers = {
            'Authorization': f'Bearer {self.api_key}',
            'Content-Type': 'application/json'
        }
        
        payload = {
            "messages": [
                {
                    "role": "system",
                    "content": "You are Grok, a chatbot inspired by the Hitchhiker's Guide to the Galaxy."
                },
                {
                    "role": "user",
                    "content": prompt
                }
            ],
            "model": "grok-4-1-fast-reasoning",
            "stream": False,
            "temperature": 0.7
        }
        
        # Add search capability for real-time data
        # Try with search first, fallback to no search if tool format is invalid
        if use_search:
            # Try different tool formats - some models may not support search tools
            payload["tools"] = [{
                "type": "live_search"
            }]
        
        try:
            response = requests.post(
                'https://api.x.ai/v1/chat/completions',
                headers=headers,
                json=payload,
                timeout=60
            )
            
            if response.status_code == 200:
                return response.json()
            elif response.status_code in [400, 422] and use_search:
                # If tools format is wrong or not supported, try without search
                print(f"⚠️  Search tools not supported for this model, retrying without search...")
                payload_no_search = payload.copy()
                payload_no_search.pop("tools", None)
                response = requests.post(
                    'https://api.x.ai/v1/chat/completions',
                    headers=headers,
                    json=payload_no_search,
                    timeout=60
                )
                if response.status_code == 200:
                    return response.json()
                else:
                    print(f"⚠️  API returned status {response.status_code}: {response.text}")
                    return None
            else:
                print(f"⚠️  API returned status {response.status_code}: {response.text}")
                return None
                
        except Exception as e:
            print(f"❌ Error calling API: {e}")
            return None
    
    def process_response(self, prompt, api_response, use_search):
        """Parse API response and prepare for insertion"""
        if not api_response:
            return None
        
        try:
            choice = api_response['choices'][0]
            usage = api_response.get('usage', {})
            
            record = {
                'id': api_response.get('id', f"grok_{int(time.time() * 1000)}"),
                'prompt': prompt,
                'response': choice['message']['content'],
                'model': api_response.get('model', 'grok-4-1-fast-reasoning'),
                'tokens_used': usage.get('total_tokens', 0),
                'prompt_tokens': usage.get('prompt_tokens', 0),
                'completion_tokens': usage.get('completion_tokens', 0),
                'has_search': use_search,
                'timestamp': datetime.now().isoformat(),
                'raw_data': json.dumps(api_response)
            }
            
            return record
            
        except Exception as e:
            print(f"❌ Error processing response: {e}")
            return None
    
    def insert_record(self, record):
        """Insert record into DuckDB"""
        try:
            self.con.execute("""
                INSERT OR REPLACE INTO raw_grok_responses 
                (id, prompt, response, model, tokens_used, prompt_tokens, 
                 completion_tokens, has_search, timestamp, raw_data)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """, (
                record['id'], record['prompt'], record['response'], 
                record['model'], record['tokens_used'], record['prompt_tokens'],
                record['completion_tokens'], record['has_search'], 
                record['timestamp'], record['raw_data']
            ))
            
            print(f"✅ [{datetime.now().strftime('%H:%M:%S')}] Response: {record['id'][:30]}... ({record['tokens_used']} tokens)")
            
        except Exception as e:
            print(f"❌ Error inserting record: {e}")
    
    def start(self):
        """Start collecting Grok responses"""
        print(f"🚀 Starting Grok collector")
        print(f"   Interval: {self.interval}s ({3600//self.interval} requests/hour)")
        print(f"   Model: grok-4-1-fast-reasoning with X search")
        print()
        
        request_count = 0
        
        while True:
            try:
                request_count += 1
                prompt = self.generate_prompt()
                
                print(f"[{request_count}] 📤 {prompt[:70]}...")
                
                # Call Grok API
                api_response = self.call_grok_api(prompt, use_search=True)
                
                # Process and store
                if api_response:
                    record = self.process_response(prompt, api_response, True)
                    if record:
                        self.insert_record(record)
                        print(f"    📊 {len(record['response'])} chars | {record['prompt_tokens']}→{record['completion_tokens']} tokens")
                
                print()
                time.sleep(self.interval)
                
            except KeyboardInterrupt:
                print("\n⚠️  Shutting down...")
                if self.con:
                    self.con.close()
                break
            except Exception as e:
                print(f"❌ Error in main loop: {e}. Retrying in {self.interval}s...")
                time.sleep(self.interval)

if __name__ == "__main__":
    api_key = os.getenv('XAI_API_KEY')
    
    if not api_key:
        print("❌ Please set XAI_API_KEY environment variable")
        print("   1. Copy .env.template to .env")
        print("   2. Add your API key to .env")
        print("   3. Run: source venv/bin/activate")
        exit(1)
    
    # Collect every 30 seconds (120 requests/hour)
    # Adjust interval to manage costs: 60s=60/hr, 300s=12/hr
    collector = GrokCollector(api_key=api_key, interval=30)
    collector.start()