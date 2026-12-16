FROM python:3.11-slim-bookworm
RUN pip install --no-cache-dir streamlit==1.41.1 pandas==2.2.3 boto3==1.35.81
WORKDIR /app
COPY app /app
CMD ["streamlit", "run", "app.py", "--server.address=0.0.0.0", "--server.port=8501"]
