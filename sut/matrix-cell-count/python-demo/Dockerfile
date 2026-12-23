# Build context is the repo root.
ARG PYTHON_VERSION=3.13-slim
FROM python:${PYTHON_VERSION}

COPY python-demo/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir --only-binary=:all: -r /tmp/requirements.txt && rm /tmp/requirements.txt

WORKDIR /app
COPY python-demo/matrix_count /app/matrix_count
ENV PYTHONUNBUFFERED=1
RUN useradd --create-home --uid 1000 matrix
USER matrix
EXPOSE 9249
ENTRYPOINT ["python", "-m", "matrix_count.main"]
