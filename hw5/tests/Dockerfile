FROM python:3.12-slim
WORKDIR /tests
ENV PYTHONUNBUFFERED=1
COPY tests/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY tests/integration ./integration
CMD ["pytest", "-v", "-p", "no:cacheprovider", "integration"]
