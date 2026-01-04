#!/bin/bash
source venv/bin/activate

# Load environment variables
if [ -f .env ]; then
    export $(cat .env | xargs)
fi

if [ -z "$XAI_API_KEY" ]; then
    echo "❌ XAI_API_KEY not set in .env file"
    echo ""
    echo "Please:"
    echo "1. Copy .env.template to .env"
    echo "2. Add your Grok API key from https://console.x.ai"
    exit 1
fi

echo "🚀 Starting Grok collector..."
echo "   API Key: ${XAI_API_KEY:0:10}...${XAI_API_KEY: -4}"
echo ""
python -m consumer.grok_collector