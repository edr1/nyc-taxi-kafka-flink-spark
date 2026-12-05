# Dashboard estático (vistas enlazadas, enero de 2024). Se construye desde dashboard/.
FROM python:3.11-slim
WORKDIR /app/dashboard
COPY requirements.txt /app/dashboard/requirements.txt
RUN pip install --no-cache-dir -r requirements.txt
COPY app.py prepare_data.py /app/dashboard/
COPY assets /app/dashboard/assets
ENV PYTHONUNBUFFERED=1 HOST=0.0.0.0 PORT=8050 MES_TLC=2024-01 MAP_STYLE=open-street-map
EXPOSE 8050
# La primera vez genera data/viajes_<mes>.parquet y las zonas (1-3 min); después arranca directo.
# prepare_data.py reutiliza ../data/historical y ../data/reference (montados desde el proyecto).
CMD ["sh", "-c", "if [ ! -f data/viajes_${MES_TLC}.parquet ] || [ ! -f data/zonas.geojson ]; then echo \"Preparando datos de ${MES_TLC}...\"; python prepare_data.py --mes ${MES_TLC}; fi && exec python app.py"]
