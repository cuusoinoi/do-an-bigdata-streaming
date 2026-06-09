# Phase 2 — Kafka Streaming (KKBox Churn)

> **Phạm vi thiết kế.** Dữ liệu KKBox là tập **lịch sử tĩnh** (ghi nhận đến 28/02/2017), không có luồng sự kiện mới sau mốc này. Phase 2 **mô phỏng** kiến trúc streaming: phát lại profile người dùng trong **tập test** qua Kafka và thực hiện **inference** bằng model đã huấn luyện sẵn. Do thiếu dữ liệu quan sát mới, hệ thống **không** xây dựng pipeline học trực tuyến (tiếp nhận stream thời gian thực kèm huấn luyện hay cập nhật model liên tục).

Triển khai **pipeline streaming local** để score churn trên tập test:

```
Kafka (producer) → Spark Structured Streaming → LightGBM predict → alerts/ → báo cáo
```

**1 message Kafka = 1 user test** — mỗi message chứa `msno` + **25 cột profile** → model LightGBM nhận **27 feature** (sau OHE gender + StandardScaler).

Phase 2 tập trung đánh giá **vận hành pipeline** (độ phủ, throughput, parity). Chất lượng model (AUC **0.978**) thuộc báo cáo **Phase 1**.

---

## 1. Mối quan hệ Phase 1 → Phase 2

| Phase | Môi trường | Việc chính | Output dùng cho Phase 2 |
|-------|------------|------------|-------------------------|
| **Phase 1** | Google Colab + Spark | Aggregate 4 CSV → train LightGBM → export artifact | `lgbm_final.pkl`, `pipeline_info.json`, `user_profile.parquet` |
| **Phase 2** | Local (Windows + Docker) | Gửi profile qua Kafka → Spark predict → ghi alert | `streaming/output/alerts/`, `streaming/output/report/` |

Colab session mới (chỉ export, không train lại): chạy **Bước 0 → 1 → 2 → 4 → 5 → 10b** (bỏ Bước 6–10 huấn luyện).

---

## 2. Kiến trúc tổng thể

Xem sơ đồ: mở preview Markdown (**Ctrl+Shift+V** trong Cursor/VS Code).

```mermaid
flowchart TB
    subgraph phase1["Phase 1 - Colab / Spark batch"]
        csv["4 CSV KKBox ~27M dong"]
        agg["Aggregate + FE BKMeans OHE Scaler"]
        train["LightGBM train AUC 0.978"]
        export["Buoc 10b export"]
        csv --> agg --> train --> export
    end

    subgraph artifacts["Artifacts local"]
        pkl["lgbm_final.pkl"]
        info["pipeline_info.json"]
        prof["user_profile.parquet 165k user test"]
    end

    subgraph phase2["Phase 2 - Local streaming"]
        prod["producer.py kafka-python"]
        kafka["Kafka topic kkbox-user-logs"]
        spark["run_stream.py Spark Streaming"]
        predict["scoring.py 27 feature predict"]
        alert["alerts batch parquet"]
        sumr["summarize_results.py"]
        prod --> kafka --> spark --> predict --> alert --> sumr
    end

    export --> prof
    train --> pkl
    train --> info
    pkl --> spark
    info --> spark
    prof --> prod
    prof --> sumr
```

### 2.1 Flow tổng quát pipeline streaming

Sơ đồ tổng quát (kiểu pipeline streaming chuẩn — tương tự tài liệu tham khảo):

```mermaid
flowchart LR
    subgraph processing ["Pipeline xu ly va du doan"]
        direction LR
        sd([Streaming Data])
        kt([Kafka Topic])
        ss[Spark Streaming]
        tm[Trained Model]
        pd[/Predicted Data/]
        sd --> kt --> ss --> tm --> pd
    end

    subgraph viz ["Bao cao ket qua"]
        direction LR
        mon[Monitor]
        pd --> mon
    end

    artifact[lgbm_final.pkl + pipeline_info.json]
    artifact --> tm

    style processing fill:#ffebee,stroke:#c62828,stroke-width:2px
    style viz fill:#e8f5e9,stroke:#2e7d32,stroke-width:2px
```

| Bước trên sơ đồ | Thành phần trong đồ án |
|-----------------|------------------------|
| **Streaming Data** | `producer.py` đọc `user_profile.parquet`, gửi ~165k message (1 user / msg) |
| **Kafka Topic** | Docker Kafka — topic `kkbox-user-logs` (3 partitions) |
| **Spark Streaming** | `run_stream.py` — Structured Streaming, trigger 10 giây |
| **Trained Model** | `lgbm_final.pkl` + `scoring.py` (27 feature → `predict_proba`) |
| **Predicted Data** | `streaming/output/alerts/batch_*.parquet` (`churn_prob`, `alert_flag`) |
| **Monitor** | `summarize_results.py` → `summary.txt` + CSV + 5 biểu đồ |

---

## 3. Công cụ & phiên bản

| Thành phần | Công cụ | Ghi chú |
|------------|---------|---------|
| Message broker | **Apache Kafka 7.5** (Confluent Docker) | `docker-compose.yml` |
| Stream processing | **Apache Spark 3.5** Structured Streaming | `local[*]`, trigger 10s |
| Kafka connector | `spark-sql-kafka-0-10_2.12:3.5.0` | Tự tải qua `--packages` |
| Producer | **kafka-python** | Gửi JSON, key = `msno` |
| Model inference | **LightGBM 4.x** + **scikit-learn** scaler params | Load từ `lgbm_final.pkl` |
| Feature transform | `scoring.py` | Khớp pipeline Colab Bước 10 |
| Báo cáo | **pandas**, **matplotlib** | `summarize_results.py` |
| Runtime | Python 3.10+, **Java 11/17**, Docker Desktop | Windows CMD đã test |

Cài dependency (mở **Command Prompt** / `cmd.exe`):

```cmd
pip install -r requirements-streaming.txt
```

Nội dung `requirements-streaming.txt`: `pyspark`, `kafka-python`, `lightgbm`, `pandas`, `pyarrow`, `numpy`, `scikit-learn`, `matplotlib`.

---

## 4. Cấu trúc thư mục

```
DoAn/
├── docker-compose.yml              # Zookeeper + Kafka
├── requirements-streaming.txt
├── PHASE2_README.md
├── kkbox_churn_prediction.ipynb    # Phase 1 — notebook Colab/Spark
└── streaming/
    ├── artifacts/                  # Artifact Phase 1 (tải từ Colab, đặt tại đây)
    │   ├── lgbm_final.pkl          # Model LightGBM
    │   ├── pipeline_info.json      # Scaler, OHE, cluster, alert_threshold
    │   └── user_profile.parquet    # ~164,994 user test + is_churn
    ├── hadoop_home/                # winutils — Spark trên Windows (tự tạo khi chạy)
    ├── producer.py                 # Kafka producer
    ├── run_stream.py               # Spark Structured Streaming + predict
    ├── scoring.py                  # Feature matrix + predict (parity offline)
    ├── test_scoring.py             # Kiểm tra artifact trước khi chạy
    ├── summarize_results.py        # Báo cáo Phase 2
    └── output/                     # Sinh ra khi chạy pipeline
        ├── checkpoint/             # Spark checkpoint
        ├── alerts/
        │   └── batch_*.parquet     # Kết quả từng micro-batch
        └── report/
            ├── summary.txt
            ├── all_scored.csv
            ├── alerts_only.csv
            ├── batch_stats.csv
            └── 01_*.png … 05_*.png
```

---

## 5. Artifact đầu vào

Phase 2 cần **3 file** trong `streaming/artifacts/`:

| File | Nguồn | Vai trò |
|------|-------|---------|
| `lgbm_final.pkl` | Phase 1 (Colab) | Model LightGBM inference |
| `pipeline_info.json` | Phase 1 (Colab) | Scaler, OHE, cluster, `alert_threshold` |
| `user_profile.parquet` | Colab Bước 10b | Tập test holdout — producer gửi Kafka |

### 5.1 `lgbm_final.pkl` và `pipeline_info.json`

Đã có từ Phase 1 — **không cần train lại** (bỏ Bước 6–10) khi chỉ cần export lại `user_profile.parquet`.

- **`lgbm_final.pkl`** — LightGBM native, AUC holdout ~**0.9782**
- **`pipeline_info.json`** — `scaler_mean`/`scaler_std`, `cluster_centers`, `feature_names` (27), `gender_categories`, `alert_threshold` (**0.7**)

### 5.2 `user_profile.parquet` — export từ Colab

Tập **test holdout** Phase 1 (split 80/20, `seed=42`). Producer đọc file này, gửi **1 Kafka message / user**.

| Nhóm cột | Số cột | Vào Kafka? | Vào model? |
|----------|--------|--------------|------------|
| `msno` | 1 | Có | Không |
| `event_time` | — | Có (producer tạo) | Không |
| Profile (gender, bd, logs agg, txn agg, cluster…) | 25 | Có | **Có** → 27 feature |
| `is_churn` | 1 | **Không** | Không (chỉ dùng offline parity) |

**25 cột profile** (`scoring.py` → `PROFILE_COLS`): members (`gender`, `bd`, `city`, `registered_via`, `membership_days`), user logs aggregate, transactions aggregate, `cluster_label`.

**Khi nào chạy lại Colab?**

| Tình huống | Các bước |
|------------|----------|
| Cùng session, còn `test_data` sau Bước 5 | Chỉ **Bước 10b** |
| Session mới / mất runtime | **Bước 0 → 1 → 2 → 4 → 5 → 10b** |

**Bước 10b** — lọc chỉ user test, ghi parquet:

```python
test_msno = test_data.select('msno').distinct()
test_dataset = dataset.join(test_msno, on='msno', how='inner')
profile_pdf = test_dataset.select(*profile_cols, 'is_churn').toPandas()
profile_pdf.to_parquet('user_profile.parquet', index=False)
```

Tải về → đặt vào `streaming/artifacts/user_profile.parquet`.

---

## 6. Thành phần pipeline

### 6.1 `producer.py` — Kafka Producer

| Tham số | Mặc định | Ý nghĩa |
|---------|----------|---------|
| `--profile` | `streaming/artifacts/user_profile.parquet` | Nguồn user |
| `--rate` | 500 msg/s | Tốc độ gửi (`2000` cho demo nhanh) |
| `--max-rows` | 0 (tất cả) | Giới hạn số user (debug) |
| `--topic` | `kkbox-user-logs` | Topic Kafka |
| `--bootstrap` | `localhost:9092` | Broker |

Hành vi:
- Đọc parquet → mỗi user 1 message JSON.
- `event_time` = `2017-03-31 12:00:00` + số thứ tự giây (metadata giả lập, **không** dùng trong model).
- Key Kafka = `msno` (phân phối đều 3 partition).
- **Không** gửi `is_churn`.

### 6.2 `run_stream.py` — Spark Structured Streaming

| Cấu hình | Giá trị |
|----------|---------|
| `startingOffsets` | `earliest` |
| `trigger` | `processingTime="10 seconds"` |
| `outputMode` | `append` + `foreachBatch` |
| `checkpointLocation` | `streaming/output/checkpoint` |
| Sink | `streaming/output/alerts/batch_XXXXX.parquet` |

Mỗi micro-batch:
1. Parse JSON Kafka → schema 27 field.
2. Lọc `msno`, `gender` not null.
3. `build_feature_matrix()` + `model.predict_proba()[:, 1]`.
4. `alert_flag = churn_prob >= threshold`.
5. Ghi parquet: `msno`, `event_time`, `churn_prob`, `alert_flag`, `scored_at`.

### 6.3 `scoring.py` — Feature & predict offline

Dùng chung cho Spark batch function và `summarize_results.py` (parity check):

```
25 profile cols → fill null → OHE gender (3 cột) → StandardScaler → 27-dim → LightGBM
```

### 6.4 `summarize_results.py` — Báo cáo Phase 2

Đọc `alerts/*.parquet`, lọc **phiên chạy mới nhất** (theo `scored_at`, gap > 10 phút = phiên khác).

**Nội dung báo cáo (không có AUC/ROC/confusion — thuộc Phase 1):**

| Mục | Mô tả |
|-----|-------|
| Độ phủ | Scored user vs `user_profile.parquet` |
| Micro-batch | Số batch, user/batch, alert/batch |
| Output scoring | Phân bố `churn_prob`, số alert @0.7 |
| Throughput | Wall-clock, user/giây, user/phút |
| Parity | Correlation streaming vs `scoring.py` offline |
| Ngưỡng vận hành | Số alert @ 0.5, 0.6, 0.7, 0.8, 0.9 |

---

## 7. Schema message Kafka

```json
{
  "msno": "ugx0CjOMzazClkFzU2xasmDZaoIqOUAZPsH1q0teWCg=",
  "event_time": "2017-03-31T12:00:01",
  "gender": "male",
  "bd": 25.0,
  "city": 1.0,
  "registered_via": 11.0,
  "membership_days": 1200.0,
  "total_active_days": 45.0,
  "total_songs_25": 100.0,
  "...": "...",
  "cluster_label": 2.0
}
```

| Cột | Kiểu | Vào model? |
|-----|------|------------|
| `msno` | string | Không (định danh) |
| `event_time` | string ISO | Không |
| 25 cột profile | float / string | **Có** |
| `is_churn` | — | Không gửi qua Kafka |

---

## 8. Hướng dẫn chạy end-to-end

Cần **3 cửa sổ CMD** (hoặc chạy tuần tự: Kafka → Spark → Producer → Summarize).

### Bước 0 — Dọn output phiên cũ (khuyến nghị)

```cmd
rmdir /s /q streaming\output\checkpoint 2>nul
rmdir /s /q streaming\output\alerts 2>nul
```

`rmdir /s /q` = xóa thư mục và toàn bộ file bên trong; `2>nul` = bỏ qua nếu thư mục chưa tồn tại.

Tránh trộn batch cũ/mới khi summarize.

### Terminal 1 — Kafka (Docker)

```cmd
cd /d "C:\Users\nguye\OneDrive\03. UIT\Ky 4\T4 Cong nghe BigData\DoAn"
docker compose up -d
docker compose ps

docker compose exec kafka kafka-topics --create --topic kkbox-user-logs --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1 --if-not-exists
```

### Terminal 2 — Spark streaming (chạy trước producer)

```cmd
python streaming\run_stream.py --timeout 300
```

- `--timeout 300`: chạy tối đa 5 phút rồi dừng (đủ cho ~165k msg).
- `--timeout 0`: chạy đến khi Ctrl+C.

Đợi log: `Waiting for events — run: python streaming/producer.py`

### Terminal 3 — Producer

```cmd
python streaming\producer.py --rate 2000
```

- ~165k message @ 2000 msg/s → **~83 giây** gửi xong.
- Spark trigger 10s → ~20 micro-batch ghi `alerts/`.

### Bước cuối — Tổng hợp báo cáo

```cmd
python streaming\summarize_results.py
```

Mở `streaming/output/report/summary.txt` và 5 file PNG.

### Thứ tự tóm tắt

```
docker compose up -d
  → run_stream.py (đang listen)
    → producer.py (gửi message)
      → run_stream.py kết thúc (hoặc timeout)
        → summarize_results.py
```

---

## 9. Output chi tiết

### 9.1 `streaming/output/alerts/batch_*.parquet`

Mỗi file = một micro-batch Spark.

| Cột | Kiểu | Ý nghĩa |
|-----|------|---------|
| `msno` | string | User ID |
| `event_time` | string | Timestamp từ producer |
| `churn_prob` | float | Xác suất churn [0, 1] |
| `alert_flag` | bool | `churn_prob >= 0.7` |
| `scored_at` | string ISO | Thời điểm Spark ghi batch |

### 9.2 `streaming/output/report/`

| File | Nội dung |
|------|----------|
| `summary.txt` | Báo cáo text đầy đủ (độ phủ, batch, throughput, parity) |
| `all_scored.csv` | 1 dòng / user — toàn bộ score phiên mới nhất |
| `alerts_only.csv` | Chỉ user `alert_flag = True` |
| `batch_stats.csv` | `batch`, `users`, `alerts` từng micro-batch |
| `01_throughput_by_minute.png` | User scored theo phút (`scored_at`) |
| `02_cumulative_users.png` | Tiến độ tích lũy user đã score |
| `03_churn_prob_output.png` | Histogram phân bố `churn_prob` output |
| `04_alert_sink.png` | Số alert vs không alert |
| `05_batch_sizes.png` | Kích thước từng micro-batch |

### 9.3 Kết quả mẫu (phiên chạy thành công)

```
Độ phủ:           164,994 / 164,994 (100%)
Micro-batch:      ~20 batch, ~8,364 user/batch (TB)
Alert @ 0.7:      12,132 (7.4%)
Thời lượng:       ~180 giây (~3 phút wall-clock)
Throughput:       ~915 user/giây
Parity offline:   correlation = 1.0, max diff = 0
```

**Giải thích throughput nhanh:**
- Mỗi message chỉ chứa **profile đã aggregate** → predict trực tiếp, không cần join/aggregate thêm.
- Producer gửi ~83s; Spark ghi batch trong ~3 phút (trigger 10s + flush cuối).
- `scored_at` gắn theo **micro-batch** (cùng timestamp trong 1 batch), không phải từng user riêng lẻ.
