FROM python:3.11-slim

WORKDIR /app

# Bắt buộc Python in log trực tiếp ra terminal của Docker (không buffer)
ENV PYTHONUNBUFFERED=1

# Cài đặt thư viện vẽ biểu đồ và chạy Dashboard
RUN pip install --no-cache-dir matplotlib>=3.9.0

# Sao chép toàn bộ mã nguồn đồ án vào Container
COPY . /app

# Mở cổng 8080 cho Web Dashboard
EXPOSE 8080

# Chạy Pipeline khởi tạo dữ liệu mẫu rồi mở Web Dashboard tại cổng 8080
CMD ["sh", "-c", "python -u run_pipeline.py --rows 200000 && python -u src/web_dashboard.py"]

