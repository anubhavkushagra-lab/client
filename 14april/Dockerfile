FROM kv-store:latest

WORKDIR /app
COPY build/storage_node .
COPY build/api_node .

RUN chmod +x storage_node api_node
