FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY duck_simulator.py .
CMD ["python", "duck_simulator.py", "--sink", "mqtt"]
