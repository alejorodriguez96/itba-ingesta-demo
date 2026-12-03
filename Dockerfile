FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY src/ ./src/
COPY soda/ ./soda/
ENV PYTHONUNBUFFERED=1
CMD ["python", "src/cdc.py", "estado"]
