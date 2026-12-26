FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
ADD https://gu-st.ru/content/lending/russian_trusted_root_ca_pem.crt russian_root_ca.crt
COPY bot.py .
CMD ["python", "-u", "bot.py"]
