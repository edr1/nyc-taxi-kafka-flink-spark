FROM python:3.11-slim
WORKDIR /app
COPY requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY app.py /app/app.py
COPY static /app/static
ENV PYTHONUNBUFFERED=1 HOST=0.0.0.0 PORT=8060
EXPOSE 8060
CMD ["python", "app.py"]
