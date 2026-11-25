FROM python:3.12-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1
COPY services/bootstrap/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY services/bootstrap/bootstrap.py .
COPY schemas /schemas
COPY migrations /migrations
CMD ["python", "bootstrap.py"]
