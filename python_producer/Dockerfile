FROM python:3.10-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY current_weather.py .

CMD ["python3", "current_weather.py", "48.8566", "2.3522"]


