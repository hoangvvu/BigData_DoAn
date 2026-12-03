# HƯỚNG DẪN CHI TIẾT VIẾT BÁO CÁO ĐỒ ÁN HỌC PHẦN NHẬP MÔN DỮ LIỆU LỚN (BIG DATA)

> **Tài liệu căn cứ:** `Yêu cầu đồ án.docx.pdf` (Mục 5, 6, 7, 8) và số liệu thực nghiệm đo trực tiếp từ hệ thống của nhóm (`DoAn/output_reports/`).
> **Quy trình phụ trách:** `Storage → Processing` (Kiến trúc Data Lake Medallion: **Bronze → Silver → Gold**).
> **Độ dài khuyến nghị:** Khoảng **30 trang A4** (không tính Trang bìa, Mục lục, Tài liệu tham khảo và Phụ lục).

---

## PHẦN 0: CHIẾN LƯỢC ĐẠT ĐIỂM TỐI ĐA THEO THANG ĐIỂM (MỤC 6.2)

Trước khi viết, hãy đối chiếu bảng thang điểm 10 để đảm bảo không bỏ sót bất kỳ tiêu chí chấm điểm nào:

| STT | Tiêu chí chấm điểm (Mục 6.2) | Trọng số | Cách đạt điểm tối đa trong báo cáo |
| :---: | :--- | :---: | :--- |
| 1 | **Mức độ hoàn thành hệ thống theo phạm vi** | **2.5** | Chứng minh pipeline chạy thông suốt từ `Bronze CSV` → `Processing` → `Silver Partitioned` + `Gold KPI` + `Web Dashboard` (kèm Docker). |
| 2 | **Thiết kế và triển khai kỹ thuật** | **2.0** | Có sơ đồ data-flow rõ ràng (Mục 5.6), Data Contract 10 → 13 cột, bảng giải thích **lý do chọn công nghệ** (Mục 5.5), mã nguồn tách module rõ ràng. |
| 3 | **Thực nghiệm và bằng chứng hoạt động** | **2.0** | Đưa đầy đủ **log thực thi thật**, bảng dữ liệu **Trước/Sau**, số liệu throughput/latency, ảnh chụp Web Dashboard và 3 biểu đồ benchmark PNG. |
| 4 | **Thể hiện đặc trưng Big Data & mở rộng** | **1.5** | Phân tích rõ 3 đặc trưng **Volume – Velocity – Veracity** bằng bảng đo thực tế 9 mốc (`100` → `200,000` bản ghi), thí nghiệm đa luồng và Partition Pruning. |
| 5 | **Phân tích kết quả và thảo luận** | **1.0** | Không chỉ đưa số liệu mà phải **giải thích được vì sao** (VD: tại sao 100 dòng chỉ nén 25.46% còn 200K dòng nén 69.01%; tại sao 8 luồng hơi chậm hơn 4 luồng). |
| 6 | **Chất lượng báo cáo và khả năng tái lập** | **1.0** | Đúng cấu trúc 9 chương (Mục 6.1), trích dẫn tài liệu chính thống, có hướng dẫn chạy `run_pipeline.py` & `docker compose up`, bảng phân công và mục khai báo AI (Mục 8). |

---

## PHẦN 1: TRANG BÌA, THÔNG TIN NHÓM & TÓM TẮT (ABSTRACT)

### 1.1. Trang bìa và thông tin nhóm
Bao gồm đầy đủ:
- **Tên đề tài:** *Thiết kế và triển khai quy trình xử lý dữ liệu lớn `Storage → Processing` cho bài toán giao dịch Thương mại điện tử theo kiến trúc Data Lake Medallion.*
- **Học phần:** Nhập môn Dữ liệu lớn (Big Data) – Lớp học phần – Giảng viên hướng dẫn.
- **Danh sách thành viên & Phân công thực tế** (bảng rõ ràng):

| Thành viên | Vai trò / Module phụ trách | Tệp mã nguồn chính | Sản phẩm bàn giao |
| :--- | :--- | :--- | :--- |
| Thành viên 1 | Data Contract & Tầng Bronze (Storage Input) | `src/config.py`, `src/step1_generate_and_profile.py` | Schema chuẩn, script sinh dữ liệu có kiểm soát lỗi (~12%), báo cáo Data Profiling (`step1_bronze_profiling.json`). |
| Thành viên 2 | Core Processing (Silver & Gold) | `src/step2_spark_processing.py` | Job làm sạch (lọc NULL, khử trùng lặp, ngoại lai, chuẩn hóa timestamp), lưu phân vùng `year/month`, tổng hợp KPI Gold & ghi log. |
| Thành viên 3 | Thực nghiệm, Web Dashboard & Đóng gói | `src/step3_benchmark_and_charts.py`, `src/web_dashboard.py`, `src/dashboard_ui.html`, `run_pipeline.py`, `Dockerfile` | 3 kịch bản benchmark đo thật, 3 biểu đồ PNG, Web Dashboard tương tác 9 mốc Volume, đóng gói Docker tái lập. |

### 1.2. Tóm tắt báo cáo (Yêu cầu: 150–250 từ)
> **Gợi ý đoạn tóm tắt hoàn chỉnh (~210 từ — có thể dùng trực tiếp hoặc hiệu chỉnh nhẹ):**
>
> Trong các hệ thống Thương mại điện tử hiện đại, dữ liệu giao dịch phát sinh với khối lượng lớn, tốc độ cao và thường chứa nhiều dữ liệu nhiễu (bản ghi trùng lặp, giá trị khuyết thiếu `NULL`, đơn giá/số lượng âm ngoại lai hoặc sai định dạng thời gian). Đồ án này thiết kế và triển khai quy trình **`Storage → Processing`** theo kiến trúc **Data Lake Medallion (Bronze → Silver → Gold)** nhằm giải quyết bài toán làm sạch, chuẩn hóa và tối ưu hóa lưu trữ dữ liệu giao dịch ở quy mô lớn. Hệ thống được xây dựng bằng Python kết hợp cơ chế xử lý theo lô, phân vùng lưu trữ nén theo thời gian (`year/month`), truy vấn tổng hợp KPI, thực nghiệm đa luồng và đóng gói tái lập bằng Docker kèm giao diện Web Dashboard giám sát trực quan. Kết quả thực nghiệm trên tập dữ liệu **200,000 bản ghi** (`18.74 MB` CSV thô) cho thấy pipeline phát hiện và loại bỏ chính xác **24,227 bản ghi lỗi (12.11%)**, giữ lại **175,773 bản ghi sạch (87.89%)** trong **4.774 giây** (thông lượng **41,892 bản ghi/giây**, độ trễ trung bình **23.87 µs/bản ghi**). Việc chuyển đổi sang định dạng nén phân vùng giúp giảm **69.01%** dung lượng lưu trữ (từ `18.74 MB` xuống `5.81 MB`) và tăng tốc truy vấn lọc theo tháng gấp **5.11 lần** (`790.24 ms` xuống `154.6 ms`) nhờ kỹ thuật *Partition Pruning*.

---

## PHẦN 2: HƯỚNG DẪN VIẾT CHI TIẾT 9 CHƯƠNG (THEO MỤC 6.1)

---

### CHƯƠNG 1. GIỚI THIỆU (~2–3 trang)

**Nội dung bắt buộc cần viết:**
1. **Bối cảnh bài toán:** Dữ liệu giao dịch thương mại điện tử phát sinh liên tục từ nhiều kênh (Web, App, cổng thanh toán), thường gặp các lỗi dữ liệu (Veracity) và phình to dung lượng (Volume) nếu lưu ở dạng CSV phẳng không phân vùng.
2. **Mục tiêu của đồ án:** Xây dựng một pipeline hoàn chỉnh, đo đạc được hiệu năng, có bằng chứng log/dashboard và có khả năng tái lập bằng 1 lệnh.
3. **Phạm vi thực hiện (Đáp ứng Mục 5.1 – Quy trình được lựa chọn):**
   - Nêu rõ vị trí trong pipeline 7 giai đoạn: `Sources → Ingestion → [Storage → Processing] → Analytics → Presentation → Decision/Action`.
   - **Ranh giới bắt đầu:** Đọc dữ liệu thô `data/bronze_raw/transactions_raw.csv` (đầu ra của giai đoạn Ingestion/Storage).
   - **Ranh giới kết thúc:** Ghi dữ liệu sạch phân vùng `data/silver_cleaned/year=2025/month=01..12/` và bảng KPI tổng hợp `data/gold_aggregated/kpi_revenue_by_category.json`.
   - **Quan hệ trước/sau:** Nhận dữ liệu từ tầng `Ingestion → Storage`; cung cấp dữ liệu chuẩn hóa, tin cậy cho tầng `Analytics` (BI/ML/Spark SQL).
4. **Câu hỏi kỹ thuật cần giải quyết:**
   - Làm thế nào tự động phát hiện và loại bỏ 4 nhóm lỗi dữ liệu phổ biến mà vẫn đảm bảo thông lượng cao?
   - Tổ chức lưu trữ phân vùng nén giúp tiết kiệm bao nhiêu dung lượng và tăng tốc truy vấn ra sao khi quy mô dữ liệu tăng từ `100` lên `200,000` bản ghi?
   - Mức độ tăng tốc khi xử lý song song đa luồng (1, 2, 4, 8 workers) trên 12 phân vùng đạt được đến đâu?

**Ảnh minh chứng chèn vào Chương 1:**
![Hình 1.1 – Vị trí quy trình Storage → Processing và ranh giới hệ thống](output_charts/screenshots/01_tab51_quy_trinh.png)
- *File ảnh:* `output_charts/screenshots/01_tab51_quy_trinh.png`

---

### CHƯƠNG 2. CƠ SỞ VÀ CÔNG NGHỆ LIÊN QUAN (~3–4 trang)

> **Lưu ý của đề bài:** *Chỉ trình bày phần kiến thức Big Data liên quan trực tiếp đến đồ án, không copy lý thuyết lan man.*

**Các mục nên trình bày ngắn gọn, đúng trọng tâm:**
1. **Đặc trưng dữ liệu lớn (5V) và bài toán xử lý theo lô (Batch Processing):** Tập trung vào 3V thể hiện rõ trong đồ án (`Volume`, `Velocity`, `Veracity`).
2. **Kiến trúc Data Lake Medallion (Bronze – Silver – Gold):**
   - *Bronze:* Lưu dữ liệu thô nguyên bản (Raw CSV), giữ lịch sử để có thể chạy lại (replay).
   - *Silver:* Dữ liệu đã làm sạch, ép kiểu, khử trùng lặp, phân vùng theo khóa thời gian.
   - *Gold:* Dữ liệu tổng hợp nghiệp vụ (KPI theo danh mục, thành phố, tháng) sẵn sàng cho tầng Analytics.
3. **Tối ưu hóa lưu trữ dữ liệu lớn:**
   - Nén dữ liệu (Compression – Gzip/Snappy) giảm I/O đĩa.
   - Phân vùng dữ liệu (*Partitioning* theo `year=YYYY/month=MM`) và cơ chế **Partition Pruning** (chỉ đọc đúng thư mục phân vùng cần truy vấn thay vì quét toàn bộ dữ liệu).
4. **Xử lý song song & phân tán (Spark / PySpark & Đa luồng):**
   - Khái niệm *Narrow Transformations* (`filter`, `withColumn`) và *Wide Transformations* (`dropDuplicates`, `groupBy`).
   - Vai trò của *Thread/Worker Pool* khi đọc/tổng hợp song song nhiều phân vùng độc lập.
5. **Container hóa với Docker:** Đảm bảo khả năng tái lập (Reproducibility – Mục 5.8) trên mọi máy tính mà không lỗi môi trường.

---

### CHƯƠNG 3. DỮ LIỆU VÀ YÊU CẦU (~4–5 trang — Đáp ứng Mục 5.2, 5.3, 5.4)

#### 3.1. Đặc trưng Big Data của bài toán (Mục 5.2 — bắt buộc ít nhất 02 đặc trưng)
Trình bày 3 đặc trưng kèm số liệu đo thực tế từ hệ thống:
1. **Volume (Khối lượng):** Khảo sát mở rộng qua 9 mốc từ `100` bản ghi (`9.66 KB`) lên `200,000` bản ghi (`18.74 MB` CSV thô), kịch bản pipeline hỗ trợ tham số `--rows` mở rộng lên hàng triệu bản ghi.
2. **Velocity (Tốc độ):** Tốc độ sinh dữ liệu đạt **91,158 bản ghi/giây** (`2.19s` cho 200K dòng); tốc độ xử lý làm sạch và ghi phân vùng đạt **41,892 bản ghi/giây** (độ trễ **23.87 µs/bản ghi**).
3. **Veracity (Độ tin cậy / Dữ liệu bẩn):** Tập dữ liệu thô chứa chính xác **12.11% bản ghi lỗi** (`24,227 / 200,000` dòng), gồm:
   - Trùng lặp khóa chính (`transaction_id`): **8,039** bản ghi (~4.02%).
   - Khuyết thiếu `NULL` (`user_id` hoặc `price`): **8,138** bản ghi (~4.07%).
   - Giá trị ngoại lai/âm (`price <= 0` hoặc `quantity <= 0`): **5,035** bản ghi (~2.52%).
   - Sai định dạng thời gian (`2025-99-99 INVALID_TIME`): **3,015** bản ghi (~1.51%).

![Hình 3.1 – Phân tích bài toán và 3 đặc trưng Big Data (Volume, Velocity, Veracity)](output_charts/screenshots/02_tab52_big_data_3v.png)
- *File ảnh:* `output_charts/screenshots/02_tab52_big_data_3v.png`

#### 3.2. Đặc tả Đầu vào – Input (Mục 5.3)
- **Nguồn & cách thu thập:** Sinh mô phỏng giao dịch Thương mại điện tử theo lô bằng `src/step1_generate_and_profile.py` (hạt giống `random.seed(42)` để đảm bảo tái lập), lưu tại `data/bronze_raw/transactions_raw.csv`.
- **Định dạng:** CSV (UTF-8, có dòng header, phân tách dấu phẩy).
- **Quy mô & tốc độ phát sinh:** `200,000` bản ghi, dung lượng `19,654,847 bytes` (`18.74 MB`), sinh trong `2.19 giây` (`91,158 rows/s`).
- **Schema đầu vào (Data Contract – 10 trường trong `src/config.py`):**

| Tên trường | Kiểu dữ liệu | Mô tả & miền giá trị |
| :--- | :--- | :--- |
| `transaction_id` | `STRING` | Khóa chính giao dịch (VD: `TXN00000001`) |
| `user_id` | `STRING` | Mã khách hàng (VD: `USR001640`) |
| `product_id` | `STRING` | Mã sản phẩm (VD: `PRD02254`) |
| `category` | `STRING` | 6 ngành hàng: `Electronics`, `Fashion`, `Home & Living`, `Beauty`, `Books`, `Sports` |
| `price` | `DOUBLE` | Đơn giá sản phẩm (`> 0`, đơn vị USD) |
| `quantity` | `INT` | Số lượng mua (`> 0`, từ 1 đến 10) |
| `event_time` | `TIMESTAMP` | Thời điểm giao dịch (`YYYY-MM-DD HH:MM:SS`) |
| `payment_method` | `STRING` | `Credit Card`, `E-Wallet`, `COD`, `Bank Transfer` |
| `city` | `STRING` | `Ho Chi Minh`, `Ha Noi`, `Da Nang`, `Hai Phong`, `Can Tho` |
| `status` | `STRING` | `COMPLETED`, `PENDING`, `CANCELLED`, `REFUNDED` |

- **Ví dụ bản ghi đầu vào (trích trực tiếp từ `transactions_raw.csv`, có cả hợp lệ & lỗi):**
```csv
transaction_id,user_id,product_id,category,price,quantity,event_time,payment_method,city,status
TXN00000001,USR001640,PRD02254,Fashion,338.7,2,2025-09-20 19:17:46,Credit Card,Can Tho,PENDING
TXN00000001,USR001640,PRD02254,Fashion,338.7,2,2025-09-20 19:17:46,Credit Card,Can Tho,PENDING
TXN00000005,USR006339,PRD02941,Home & Living,907.57,-1,2025-10-11 09:35:35,Bank Transfer,Can Tho,COMPLETED
TXN00000006,USR019214,PRD02963,Books,,2,2025-01-18 19:06:51,E-Wallet,Da Nang,COMPLETED
```

![Hình 3.2 – Đặc tả Input, Schema 10 trường và phân bố lỗi tầng Bronze](output_charts/screenshots/03_tab53_input_schema.png)
- *File ảnh:* `output_charts/screenshots/03_tab53_input_schema.png`

#### 3.3. Đặc tả Đầu ra – Output (Mục 5.4)
Mô tả chính xác 4 nhóm đầu ra:
1. **Dữ liệu đã lưu tầng Silver (`data/silver_cleaned/`):**
   - 12 thư mục phân vùng theo `year=2025/month=01` đến `month=12`, mỗi thư mục chứa tệp nén `part-00000.snappy.parquet.gz`.
   - Tổng dung lượng sau nén: **5.81 MB** (`5,947.62 KB`), giảm **69.01%** so với Bronze CSV (`18.74 MB`).
2. **Bảng dữ liệu đã xử lý (`silver_cleaned` – 13 cột):** Giữ 10 cột chuẩn hóa (đã ép kiểu số/thời gian, sạch 100%) + sinh mới 3 cột:
   - `total_amount` (`DOUBLE`): `round(price * quantity, 2)`
   - `year` (`INT`) và `month` (`INT`): trích xuất từ `event_time` làm khóa phân vùng.
3. **Dữ liệu tổng hợp KPI tầng Gold (`data/gold_aggregated/kpi_revenue_by_category.json`):** Định dạng JSON chứa doanh thu, tổng đơn, tổng sản phẩm bán, AOV theo từng danh mục.
4. **Báo cáo số liệu, Log & Web Dashboard:** `output_reports/step2_processing_summary.json`, `volume_comparison_history.json`, `pipeline_execution.log` và Web Dashboard tại `http://localhost:8080`.

- **Ví dụ bản ghi đầu ra tầng Silver (JSON nén):**
```json
{
  "transaction_id": "TXN00000001",
  "user_id": "USR001640",
  "product_id": "PRD02254",
  "category": "Fashion",
  "price": 338.7,
  "quantity": 2,
  "total_amount": 677.4,
  "event_time": "2025-09-20 19:17:46",
  "year": 2025,
  "month": 9,
  "payment_method": "Credit Card",
  "city": "Can Tho",
  "status": "PENDING"
}
```

- **Ví dụ đầu ra tầng Gold (`data/gold_aggregated/kpi_revenue_by_category.json`):**
```json
[
  {
    "category": "Sports",
    "total_orders": 14710,
    "total_items_sold": 81010,
    "total_revenue": 61438926.01,
    "avg_order_value": 4176.68
  },
  {
    "category": "Electronics",
    "total_orders": 14759,
    "total_items_sold": 81341,
    "total_revenue": 61178597.21,
    "avg_order_value": 4145.17
  }
]
```

![Hình 3.3 – Đặc tả Output: Cây phân vùng Silver, Schema 13 cột và KPI đầu ra](output_charts/screenshots/04_tab54_output_silver_gold.png)
- *File ảnh:* `output_charts/screenshots/04_tab54_output_silver_gold.png`

---

### CHƯƠNG 4. THIẾT KẾ HỆ THỐNG (~4–5 trang — Đáp ứng Mục 5.5, 5.6)

#### 4.1. Sơ đồ kiến trúc & Luồng dữ liệu Data-Flow (Mục 5.6)
Chèn trực tiếp hình ảnh sơ đồ đã chụp từ Web Dashboard (hoặc vẽ lại từ sơ đồ Mermaid bên dưới):

![Hình 4.1 – Sơ đồ kiến trúc và luồng dữ liệu Data-Flow (Input → Bronze → Processing → Silver/Gold)](output_charts/screenshots/05_tab56_so_do_luong.png)
- *File ảnh:* `output_charts/screenshots/05_tab56_so_do_luong.png`

```mermaid
flowchart LR
    A["Input<br/>step1_generate_and_profile.py<br/>(Batch Generator)"] -->|CSV UTF-8| B["Bronze Layer<br/>data/bronze_raw/<br/>transactions_raw.csv"]
    B -->|Read CSV Stream| C["Processing Engine<br/>step2_spark_processing.py<br/>(Null, Dedup, Outlier, Date, Enrich)"]
    C -->|Gzip Partitioned<br/>year=/month=| D["Silver Layer<br/>data/silver_cleaned/<br/>12 Partitions"]
    C -->|Aggregate KPI| E["Gold Layer<br/>data/gold_aggregated/<br/>kpi_revenue_by_category.json"]
    C -->|Metrics & Logs| F["Reports & Logs<br/>output_reports/*.json<br/>pipeline_execution.log"]
    D -->|Partition Pruning &<br/>Parallel Benchmark| G["Benchmark<br/>step3_benchmark_and_charts.py"]
    F -->|HTTP REST JSON| H["Web Dashboard<br/>src/web_dashboard.py<br/>http://localhost:8080"]
```

**Bảng giao thức, định dạng và nơi xử lý/lưu trữ:**
- `Input → Bronze`: Ghi theo lô định dạng CSV UTF-8 vào thư mục `data/bronze_raw/`.
- `Bronze → Processing`: Đọc tuần tự luồng bản ghi, áp dụng 4 tầng lọc chất lượng và làm giàu (`total_amount`, `year`, `month`).
- `Processing → Silver`: Ghi nén Gzip chia thành 12 phân vùng `year=2025/month=01..12/` trong `data/silver_cleaned/`.
- `Silver → Gold`: Tổng hợp KPI theo danh mục/thành phố/tháng ra JSON tại `data/gold_aggregated/` và `output_reports/`.
- `Reports → Web Dashboard`: Phục vụ qua HTTP REST (`GET /api/report`, `POST /api/run-volume`, `GET /charts/*.png`).

#### 4.2. Lựa chọn công nghệ và giải thích vai trò (Mục 5.5)
> **Yêu cầu chặt của đề bài:** *Không chấp nhận chỉ liệt kê tên công cụ mà không mô tả lý do lựa chọn và vị trí trong kiến trúc.*

| Công nghệ | Vai trò trong hệ thống | Lý do lựa chọn | Vị trí trong kiến trúc |
| :--- | :--- | :--- | :--- |
| **Python 3.11 / 3.14** | Ngôn ngữ triển khai toàn bộ pipeline, benchmark và web server. | Hệ sinh thái xử lý dữ liệu mạnh, cú pháp rõ ràng, dễ phối hợp giữa 3 thành viên. | Toàn pipeline |
| **CSV (UTF-8)** | Định dạng lưu trữ dữ liệu thô ban đầu. | Phổ biến nhất ở các hệ thống giao dịch nguồn, dễ kiểm chứng bản ghi lỗi trước xử lý. | Tầng Bronze (Storage) |
| **Kiến trúc Data Lake Medallion** | Phân tách rõ dữ liệu thành 3 tầng Bronze / Silver / Gold. | Dễ truy vết nguồn gốc dữ liệu, tách biệt dữ liệu thô và dữ liệu sạch phục vụ phân tích. | Toàn bộ tầng Storage |
| **Cơ chế xử lý theo lô (Batch Processing / Mô hình PySpark)** | Lọc `NULL`, khử trùng lặp theo khóa chính, lọc ngoại lai, chuẩn hóa timestamp và tổng hợp KPI. | Chạy độc lập không lỗi phụ thuộc JVM trên máy demo, vẫn tuân thủ đúng logic Transform/Aggregate của Spark DataFrame. | Tầng Processing |
| **Lưu trữ nén phân vùng (`year/month`, Gzip)** | Lưu dữ liệu sạch theo 12 phân vùng tháng. | Giảm **69.01%** dung lượng đĩa và cho phép *Partition Pruning* khi truy vấn theo thời gian. | Tầng Silver (Storage) |
| **ThreadPoolExecutor (Đa luồng)** | Thực nghiệm đọc và tổng hợp song song 12 phân vùng Silver. | Đánh giá thực tế tốc độ tăng tốc (*Speedup*) khi tăng số worker từ 1 → 2 → 4 → 8 luồng. | Benchmark (Step 3) |
| **JSON** | Lưu KPI tầng Gold, báo cáo số liệu và lịch sử 9 mốc Volume. | Cấu trúc nhẹ, đọc trực tiếp bởi Web Dashboard và các công cụ BI. | Tầng Gold & API |
| **Matplotlib** | Tự động vẽ 3 biểu đồ thực nghiệm PNG độ phân giải 150 DPI. | Xuất ảnh chất lượng cao, đồng bộ trực tiếp với số đo thực nghiệm mới nhất. | Benchmark & Báo cáo |
| **Python `http.server` + HTML/JS/SVG** | Cung cấp giao diện Web Dashboard giám sát Mục 5.1–5.8 và đổi Volume trực tiếp. | Không cần cài framework nặng, chạy hoàn toàn offline khi bảo vệ đồ án. | Presentation / Demo |
| **Docker & Docker Compose** | Đóng gói toàn bộ môi trường Python, thư viện và pipeline thành Container. | Đảm bảo tái lập 100% (`docker compose up --build`) trên máy giảng viên không gặp lỗi phiên bản. | Triển khai & Tái lập |

---

### CHƯƠNG 5. CÀI ĐẶT VÀ TRIỂN KHAI (~3–4 trang — Đáp ứng Mục 5.8)

1. **Môi trường triển khai:**
   - Hỗ trợ 2 chế độ: Chạy trực tiếp trên Windows (`Python 3.11+`, `matplotlib>=3.9.0`) hoặc chạy cô lập trong Docker (`python:3.11-slim`, cổng `8080`).
2. **Cấu trúc mã nguồn dự án:** Trích cây thư mục từ `README.md` (`data/`, `src/`, `output_reports/`, `output_charts/`, `run_pipeline.py`, `Dockerfile`, `docker-compose.yml`).
3. **Cài đặt các quy tắc xử lý lỗi (Data Quality Rules trong `src/step2_spark_processing.py`):**
   - Bước 1 – Lọc `NULL`: Kiểm tra rỗng trên `transaction_id`, `user_id`, `price`, `quantity`.
   - Bước 2 – Khử trùng lặp: Dùng tập băm `seen_txn_ids` (`O(1)` lookup) theo `transaction_id`.
   - Bước 3 – Lọc ngoại lai: Ép kiểu `float(price)`, `int(quantity)`, loại bỏ mọi bản ghi có `price <= 0` hoặc `quantity <= 0`.
   - Bước 4 – Chuẩn hóa thời gian: Parse `datetime.strptime(event_time, "%Y-%m-%d %H:%M:%S")`, loại bỏ bản ghi sai định dạng (`INVALID_TIME`).
   - Bước 5 – Làm giàu & Phân vùng: Tính `total_amount = round(price * quantity, 2)`, tách `(year, month)` để ghi vào `year=2025/month=MM/`.
4. **Hướng dẫn chạy hệ thống (Khả năng tái lập):**
   - **Cách 1 – Bằng Docker (Khuyến nghị):**
     ```powershell
     cd DoAn
     docker compose up --build
     ```
     Container tự động chạy `run_pipeline.py --rows 200000` và mở Web Dashboard tại `http://localhost:8080`.
   - **Cách 2 – Chạy trực tiếp bằng Python:**
     ```powershell
     py -m pip install -r requirements.txt
     py run_pipeline.py --rows 200000
     py src/web_dashboard.py
     ```

---

### CHƯƠNG 6. THỰC NGHIỆM VÀ ĐÁNH GIÁ (~5–6 trang — Đáp ứng Mục 5.7)

> **Điểm mạnh của đồ án:** Toàn bộ số liệu dưới đây đều được **đo đạc thực tế** bằng `time.perf_counter()` trong `src/step3_benchmark_and_charts.py`, không dùng số giả định.

#### 6.1. Kịch bản Thí nghiệm 1: Khả năng mở rộng theo khối lượng dữ liệu (Volume Scaling)
- **Mục tiêu:** Đo thời gian xử lý, thông lượng, độ trễ/bản ghi và hiệu quả nén khi tăng dần số lượng bản ghi qua 9 mốc: `100` → `500` → `1,000` → `1,500` → `5,000` → `10,000` → `50,000` → `100,000` → `200,000`.
- **Bảng số liệu đo thực tế (trích từ `output_reports/volume_comparison_history.json`):**

| Volume (bản ghi) | Bản ghi sạch | Bản ghi lỗi | Bronze CSV | Silver nén | Tiết kiệm | Thời gian xử lý (Step 2) | Thông lượng (dòng/s) | Độ trễ (µs/dòng) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **100** | 89 (89.00%) | 11 | 9.66 KB | 7.20 KB | -25.46% | 0.353 s | 283 | 3,532.08 |
| **500** | 447 (89.40%) | 53 | 48.08 KB | 21.25 KB | -55.79% | 0.401 s | 1,247 | 801.50 |
| **1,000** | 888 (88.80%) | 112 | 96.01 KB | 37.13 KB | -61.33% | 0.442 s | 2,261 | 442.12 |
| **1,500** | 1,328 (88.53%) | 172 | 144.14 KB | 52.58 KB | -63.52% | 0.425 s | 3,533 | 283.03 |
| **5,000** | 4,403 (88.06%) | 597 | 479.90 KB | 157.33 KB | -67.22% | 0.828 s | 6,041 | 165.51 |
| **10,000** | 8,781 (87.81%) | 1,219 | 960.45 KB | 305.51 KB | -68.19% | 0.807 s | 12,389 | 80.71 |
| **50,000** | 43,922 (87.84%) | 6,078 | 4.69 MB | 1.46 MB | -68.91% | 1.641 s | 30,477 | 32.81 |
| **100,000** | 87,906 (87.91%) | 12,094 | 9.37 MB | 2.91 MB | -68.96% | 2.451 s | 40,802 | 24.51 |
| **200,000** | 175,773 (87.89%) | 24,227 | 18.74 MB | 5.81 MB | -69.01% | 4.774 s | 41,892 | 23.87 |

- **Phân tích số liệu (rất quan trọng cho tiêu chí 1.0 điểm Phân tích):**
  1. *Khấu hao chi phí cố định (Amortization):* Ở mốc nhỏ (`100` dòng), việc tạo 12 thư mục phân vùng và ghi header Gzip tốn chi phí cố định nên tỷ lệ tiết kiệm chỉ đạt **25.46%** và độ trễ tới **3,532 µs/dòng**. Khi tăng lên `50,000 – 200,000` dòng, chi phí cố định trở nên không đáng kể: hiệu quả nén bão hòa ở mức tối ưu **~69.01%** và thông lượng tăng gần **148 lần** (từ `283` lên `41,892 dòng/s`), độ trễ giảm còn **23.87 µs/dòng**.
  2. *Tính tuyến tính khi mở rộng:* Từ `100,000` lên `200,000` dòng (gấp `2.0×` dữ liệu), thời gian xử lý tăng từ `2.451s` lên `4.774s` (gấp `1.95×`), chứng tỏ thuật toán có độ phức tạp tuyến tính $O(N)$ ổn định.

![Hình 6.1 – Biểu đồ Thí nghiệm 1: Thời gian thực thi đo thực tế theo số lượng bản ghi](output_charts/exp1_volume_scaling.png)
- *File ảnh:* `output_charts/exp1_volume_scaling.png`

#### 6.2. Kịch bản Thí nghiệm 2: Xử lý song song đa luồng (Parallelism / Speedup)
- **Kịch bản:** Đọc, giải nén và tổng hợp doanh thu trên 12 phân vùng Silver (`175,773` bản ghi sạch, lặp 8 vòng để tạo tải I/O + CPU rõ rệt) với `1`, `2`, `4`, `8` luồng (`ThreadPoolExecutor`).
- **Kết quả đo thực tế (`step3_benchmark_metrics.json`):**

| Số luồng (Workers) | Thời gian hoàn thành (giây) | Hệ số tăng tốc (Speedup so với 1 luồng) |
| :---: | :---: | :---: |
| **1 luồng** | **17.720 s** | 1.00× |
| **2 luồng** | **11.758 s** | **1.51×** |
| **4 luồng** | **8.961 s** | **1.98×** |
| **8 luồng** | **9.248 s** | **1.92×** |

- **Phân tích kỹ thuật (điểm cộng lớn khi vấn đáp):**
  - Khi tăng từ `1` lên `4` luồng, thời gian giảm gần một nửa (**tăng tốc 1.98×**) vì thao tác giải nén Gzip (`zlib` C-extension) giải phóng khóa GIL của Python nên chạy song song thực sự trên nhiều nhân CPU.
  - Khi tăng lên `8` luồng, thời gian hơi tăng nhẹ (`9.248s` so với `8.961s`) do **điểm nghẽn GIL (Global Interpreter Lock)** ở bước `json.loads()` trong Python và chi phí chuyển ngữ cảnh (*context switching*) vượt quá lợi ích song song. Đây chính là minh chứng thực tế giải thích vì sao ở quy mô lớn hơn cần chuyển sang đa tiến trình (`multiprocessing`) hoặc cụm phân tán **Apache Spark (JVM)**.

![Hình 6.2 – Biểu đồ Thí nghiệm 2: Thời gian đọc & tổng hợp 12 phân vùng theo số luồng](output_charts/exp2_cpu_parallelism.png)
- *File ảnh:* `output_charts/exp2_cpu_parallelism.png`

#### 6.3. Kịch bản Thí nghiệm 3: Tối ưu lưu trữ & Truy vấn (Bronze CSV vs Silver Partitioned)
- **Kịch bản:** So sánh dung lượng đĩa và thời gian thực thi câu truy vấn *"Tính tổng doanh thu các đơn `COMPLETED` trong Tháng 06/2025"* giữa Bronze CSV (phải quét toàn bộ 200,000 dòng) và Silver Partitioned (chỉ đọc đúng phân vùng `year=2025/month=06/`).
- **Kết quả đo thực tế:**

| Tiêu chí | Bronze Raw CSV (Quét toàn bộ) | Silver nén phân vùng (Partition Pruning) | Mức cải thiện |
| :--- | :---: | :---: | :---: |
| **Dung lượng lưu trữ** | `18.74 MB` | `5.81 MB` | **Giảm 69.01%** |
| **Thời gian truy vấn tháng 06** | `790.24 ms` | `154.60 ms` | **Nhanh hơn 5.11×** |

![Hình 6.3 – Biểu đồ Thí nghiệm 3: So sánh dung lượng và thời gian truy vấn (Bronze CSV vs Silver)](output_charts/exp3_storage_comparison.png)
- *File ảnh:* `output_charts/exp3_storage_comparison.png`

---

### CHƯƠNG 7. KẾT QUẢ DEMO (~4–5 trang — Đáp ứng Mục 5.7)

#### 7.1. Luồng demo từ Input đến Output
Mô tả các bước demo trực tiếp trên máy/Docker:
1. Chạy `docker compose up --build` (hoặc `py run_pipeline.py --rows 200000 && py src/web_dashboard.py`).
2. Kiểm tra log thực thi theo từng pha (`BronzeReader` → `FilterStage` → `ParquetWriter` → `SparkSQLAggregator`).
3. Mở Web Dashboard tại `http://localhost:8080`, trình diễn tính năng chuyển đổi nhanh các mốc Volume (`100`, `500`, `1,000`, `1,500`, ..., `200,000`) và đối chiếu trực tiếp kết quả.

#### 7.2. Log thực thi thật của Pipeline (`output_reports/pipeline_execution.log`)
Chép nguyên văn đoạn log sau vào báo cáo (dùng font monospace `Consolas` / `Courier New`):

```text
2026-11-23 13:16:36.768 INFO  [JobScheduler] Starting job: Storage_To_Processing_Medallion (input=transactions_raw.csv)
2026-11-23 13:16:36.783 INFO  [BronzeReader] Scanning input file /app/data/bronze_raw/transactions_raw.csv (size=18.74 MB / 19194.19 KB)
2026-11-23 13:16:39.497 INFO  [FilterStage] Completed cleaning 200,000 rows in 2.669s -> Valid=175,773, Dropped=24,227 (Dup=8,039, Null=8,138, Outlier=5,035, BadDate=3,015)
2026-11-23 13:16:41.539 INFO  [ParquetWriter] Committed 12 partitions to silver_cleaned in 1.83s (Compressed size=5.81 MB / 5947.62 KB)
2026-11-23 13:16:41.542 INFO  [SparkSQLAggregator] Executed 3 analytical queries on Silver dataset in 2.3 ms
2026-11-23 13:16:41.542 INFO  [JobScheduler] Job finished successfully: TotalTime=4.774s | Throughput=41,892 rows/s | AvgRowLatency=23.87 us/row | StorageReduction=69.01%
```

#### 7.3. Ảnh chụp màn hình Web Dashboard (Minh chứng trực quan)
Chèn lần lượt 4 ảnh chụp màn hình Tab 5.7 đã chuẩn bị sẵn:

1. **So sánh đa mốc Volume (biểu đồ thời gian, dung lượng và bảng 9 mốc):**
   ![Hình 7.1 – Giao diện so sánh thực nghiệm theo 9 mốc Volume (100 → 200,000 bản ghi)](output_charts/screenshots/06_tab57_volume_comparison.png)
   - *File ảnh:* `output_charts/screenshots/06_tab57_volume_comparison.png`

2. **Chỉ số Throughput/Latency, Chất lượng dữ liệu & Bảng dữ liệu Trước/Sau xử lý:**
   ![Hình 7.2 – Chỉ số hiệu năng, biểu đồ chất lượng dữ liệu và bảng đối chiếu Trước/Sau xử lý](output_charts/screenshots/07_tab57_quality_before_after.png)
   - *File ảnh:* `output_charts/screenshots/07_tab57_quality_before_after.png`

3. **Kết quả 3 truy vấn tổng hợp (theo Danh mục, Khu vực, Tháng kèm 12 phân vùng Silver):**
   ![Hình 7.3 – Kết quả truy vấn tổng hợp tầng Gold theo danh mục, khu vực và 12 phân vùng tháng](output_charts/screenshots/08_tab57_sql_benchmark_log.png)
   - *File ảnh:* `output_charts/screenshots/08_tab57_sql_benchmark_log.png`

4. **Biểu đồ benchmark tích hợp và khung Log thực thi trên Web:**
   ![Hình 7.4 – Biểu đồ thực nghiệm tổng hợp và Nhật ký thực thi trên Web Dashboard](output_charts/screenshots/09_tab57_benchmark_and_log.png)
   - *File ảnh:* `output_charts/screenshots/09_tab57_benchmark_and_log.png`

---

### CHƯƠNG 8. THẢO LUẬN (~2–3 trang)

1. **Điểm mạnh của hệ thống:**
   - Kiến trúc Medallion rõ ràng, tách biệt dữ liệu thô – sạch – tổng hợp; có Data Contract minh bạch.
   - Kết quả thực nghiệm đều là số đo thật qua 9 mốc Volume, có thể kiểm chứng trực tiếp trên Web Dashboard chỉ bằng một cú click.
   - Đóng gói Docker giúp tái lập nhanh gọn, không phụ thuộc cài đặt thủ công.
2. **Hạn chế kỹ thuật (nêu trung thực để tăng tính học thuật):**
   - Trong bản triển khai hiện tại trên máy đơn/container nhẹ, `step2_spark_processing.py` sử dụng thư viện chuẩn Python (`csv`, `gzip`, `json`) để mô phỏng luồng xử lý và lưu trữ phân vùng kiểu Parquet nhằm tránh phụ thuộc nặng vào Java/Hadoop trên Windows; do đó vẫn chịu giới hạn GIL khi xử lý đa luồng bằng Python thuần (như đã chứng minh ở Thí nghiệm 2).
   - Khử trùng lặp bằng `set` trong RAM (`seen_txn_ids`) chạy rất nhanh ở mức vài trăm nghìn đến vài triệu bản ghi, nhưng sẽ gặp giới hạn bộ nhớ nếu dữ liệu đạt hàng tỷ dòng.
3. **Bài học kỹ thuật & Hướng cải tiến:**
   - Khi triển khai thực tế ở quy mô lớn hơn (hàng trăm GB / TB), cần thay engine xử lý bằng cụm **Apache Spark (PySpark)** chạy trên **HDFS / MinIO S3**, ghi định dạng nhị phân cột thực sự (**Apache Parquet / Delta Lake**) với nén Snappy và dùng `DataFrame.dropDuplicates()` phân tán theo shuffle partition.
   - Tích hợp thêm tầng `Ingestion` (Apache Kafka) ở đầu vào và tầng `Presentation` (Apache Superset / Power BI) kết nối trực tiếp vào tầng Gold.

---

### CHƯƠNG 9. KẾT LUẬN (~1–2 trang)

- **Mức độ đạt mục tiêu:** Hoàn thành đầy đủ phạm vi `Storage → Processing`, đáp ứng toàn bộ 8 mục bắt buộc (5.1–5.8) và có đầy đủ minh chứng log, số liệu đo thật, biểu đồ và Web Dashboard.
- **Kết quả chính:** Xử lý sạch `200,000` bản ghi trong `4.774s` (`41,892 rows/s`), loại chính xác `24,227` bản ghi lỗi (`12.11%`), giảm `69.01%` dung lượng đĩa và tăng tốc truy vấn theo tháng `5.11×`.
- **Khả năng tích hợp:** Dữ liệu tầng Silver có schema chuẩn hóa 13 cột và tầng Gold JSON sẵn sàng làm đầu vào cho các nhóm phụ trách giai đoạn `Analytics` và `Presentation`.

---

## PHẦN 3: TÀI LIỆU THAM KHẢO & PHỤ LỤC

### Tài liệu tham khảo (gợi ý trích dẫn chuẩn IEEE / APA)
1. Apache Software Foundation, *Apache Spark Documentation – Spark SQL, DataFrames and Datasets Guide*, 2025. [Online]. Available: https://spark.apache.org/docs/latest/sql-programming-guide.html
2. Apache Software Foundation, *Apache Parquet Documentation – File Format & Columnar Storage*, 2025. [Online]. Available: https://parquet.apache.org/docs/
3. Databricks, *Medallion Architecture (Bronze, Silver, Gold Layers)*, 2025. [Online]. Available: https://www.databricks.com/glossary/medallion-architecture
4. J. Dean and S. Ghemawat, "MapReduce: Simplified data processing on large clusters," *Communications of the ACM*, vol. 51, no. 1, pp. 107–113, 2008.
5. M. Kleppmann, *Designing Data-Intensive Applications*, O'Reilly Media, 2017.
6. Bài giảng học phần *Nhập môn Dữ liệu lớn* (Chương 1 – Chương 5).

### Phụ lục A: Checklist minh chứng cần nộp (Đáp ứng Mục 7)
- [ ] **Báo cáo giữa kỳ:** Xuất file PDF theo đúng 9 chương trên.
- [ ] **Mã nguồn & cấu hình:** Nộp repository GitHub (`https://github.com/hoangvvu/BigData_DoAn.git`) kèm `README.md`, `Dockerfile`, `docker-compose.yml`, `requirements.txt`.
- [ ] **Dữ liệu:** Script sinh dữ liệu `src/step1_generate_and_profile.py` (không cần nộp file CSV thô lớn) + tệp KPI mẫu `data/gold_aggregated/kpi_revenue_by_category.json`.
- [ ] **Minh chứng demo:** Toàn bộ 3 biểu đồ PNG trong `output_charts/`, 9 ảnh chụp màn hình trong `output_charts/screenshots/`, và tệp `output_reports/pipeline_execution.log`.
- [ ] **Bảng phân công đóng góp của từng thành viên.**

### Phụ lục B: Khai báo sử dụng công cụ AI (Đáp ứng Mục 8 – Tính trung thực học thuật)
> Đề bài yêu cầu ghi ngắn gọn trong phụ lục nếu có sử dụng AI. Bạn có thể chèn bảng mẫu sau:

| Công cụ AI | Mục đích sử dụng | Phần nhóm tự kiểm tra, thực nghiệm và chỉnh sửa |
| :--- | :--- | :--- |
| Trợ lý lập trình AI | Gợi ý cấu trúc giao diện Web Dashboard (HTML/CSS/SVG), hỗ trợ tối ưu script benchmark và rà soát cấu trúc báo cáo theo đề cương. | Nhóm tự thiết kế bài toán, Data Contract, chạy thực nghiệm đo số liệu trực tiếp trên môi trường máy/Docker, kiểm chứng kết quả Trước/Sau xử lý và chịu trách nhiệm giải thích toàn bộ mã nguồn khi bảo vệ. |

### Phụ lục C: Danh mục toàn bộ ảnh minh chứng đã chuẩn bị sẵn

| STT | Tên file ảnh | Đường dẫn trong thư mục `DoAn/` | Nên chèn vào mục nào |
| :---: | :--- | :--- | :--- |
| 1 | `01_tab51_quy_trinh.png` | `output_charts/screenshots/01_tab51_quy_trinh.png` | Chương 1 (Mục 1.3 / 5.1) |
| 2 | `02_tab52_big_data_3v.png` | `output_charts/screenshots/02_tab52_big_data_3v.png` | Chương 3 (Mục 3.1 / 5.2) |
| 3 | `03_tab53_input_schema.png` | `output_charts/screenshots/03_tab53_input_schema.png` | Chương 3 (Mục 3.2 / 5.3) |
| 4 | `04_tab54_output_silver_gold.png` | `output_charts/screenshots/04_tab54_output_silver_gold.png` | Chương 3 (Mục 3.3 / 5.4) |
| 5 | `05_tab56_so_do_luong.png` | `output_charts/screenshots/05_tab56_so_do_luong.png` | Chương 4 (Mục 4.1 / 5.6) |
| 6 | `exp1_volume_scaling.png` | `output_charts/exp1_volume_scaling.png` | Chương 6 (Thí nghiệm 1) |
| 7 | `exp2_cpu_parallelism.png` | `output_charts/exp2_cpu_parallelism.png` | Chương 6 (Thí nghiệm 2) |
| 8 | `exp3_storage_comparison.png` | `output_charts/exp3_storage_comparison.png` | Chương 6 (Thí nghiệm 3) |
| 9 | `06_tab57_volume_comparison.png` | `output_charts/screenshots/06_tab57_volume_comparison.png` | Chương 7 (Demo Volume) |
| 10 | `07_tab57_quality_before_after.png` | `output_charts/screenshots/07_tab57_quality_before_after.png` | Chương 7 (Trước/Sau & KPI) |
| 11 | `08_tab57_sql_benchmark_log.png` | `output_charts/screenshots/08_tab57_sql_benchmark_log.png` | Chương 7 (Truy vấn Gold) |
| 12 | `09_tab57_benchmark_and_log.png` | `output_charts/screenshots/09_tab57_benchmark_and_log.png` | Chương 7 (Benchmark & Log) |
