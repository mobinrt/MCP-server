"""Bounded loopback fixture for the synthetic demo. Never expose as a service."""

import json
import os
import sys
from http.server import BaseHTTPRequestHandler, HTTPServer

from transformers import AutoModelForCausalLM, AutoTokenizer

if len(sys.argv) != 2:
    sys.exit("Pass a trusted local SmolLM2-135M-Instruct snapshot directory")
tokenizer = AutoTokenizer.from_pretrained(sys.argv[1], local_files_only=True)
model = AutoModelForCausalLM.from_pretrained(
    sys.argv[1], local_files_only=True, use_safetensors=True
)


class Handler(BaseHTTPRequestHandler):
    def do_POST(self):
        size = int(self.headers.get("Content-Length", 0))
        if self.path != "/v1/chat/completions" or not 1 <= size <= 65536:
            self.send_error(400)
            return
        data = json.loads(self.rfile.read(size))
        prompt = tokenizer.apply_chat_template(
            data["messages"], tokenize=False, add_generation_prompt=True
        )
        tokens = tokenizer(
            prompt, return_tensors="pt", truncation=True, max_length=1024
        )
        out = model.generate(**tokens, max_new_tokens=50, do_sample=False)
        answer = tokenizer.decode(
            out[0][len(tokens.input_ids[0]) :], skip_special_tokens=True
        )
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.end_headers()
        self.wfile.write(
            json.dumps({"choices": [{"message": {"content": answer}}]}).encode()
        )


with HTTPServer(("127.0.0.1", 18913), Handler) as fixture:
    fixture.timeout = 120
    print("Ready for local model requests", flush=True)
    for _ in range(int(os.getenv("DEMO_REQUESTS", "1"))):
        fixture.handle_request()
