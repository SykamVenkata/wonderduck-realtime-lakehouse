# Simulated robot: the simulator stands in for `robotctl monitor --json` and feeds the real edge publisher.
# Build context is the repo root (see docker-compose.yml).
FROM python:3.12-slim
WORKDIR /app
COPY edge/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY simulator/duck_simulator.py edge/edge_publisher.py ./
ENV PYTHONUNBUFFERED=1
CMD ["sh", "-c", "python duck_simulator.py --hz ${SIM_HZ:-10} | python edge_publisher.py --sink mqtt"]
