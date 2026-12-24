FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt ./requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY server.py ./server.py
COPY intel.py ./intel.py
COPY scheduler.py ./scheduler.py
COPY market_data.py ./market_data.py
COPY catalog.py ./catalog.py
COPY scanner.py ./scanner.py
COPY trading_status.py ./trading_status.py
COPY documents.py ./documents.py
COPY debate.py ./debate.py
COPY research.py ./research.py
COPY forecast.py ./forecast.py
COPY state_store.py ./state_store.py
COPY intel_jobs.py ./intel_jobs.py
COPY storage_admin.py ./storage_admin.py
ENV HOST=0.0.0.0
ENV PYTHONUNBUFFERED=1
ENV STOCKLENS_INTEL_DB=/data/stock_intel.sqlite3
RUN mkdir -p /data
EXPOSE 8000
CMD ["python", "-u", "server.py"]
