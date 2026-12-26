FROM python:3.11-alpine
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY ingestor.py .
RUN echo '*/5 * * * * cd /app && /usr/local/bin/python -u ingestor.py > /proc/1/fd/1 2>&1' > /etc/crontabs/root
CMD ["sh", "-c", "python -u ingestor.py --all; exec crond -f -l 8"]
