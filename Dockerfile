# One image is used for the coordinator and all three storage nodes;
# docker-compose.yml gives each container its own command.
FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY node.py coordinator.py client.py ./
ENV PYTHONUNBUFFERED=1
