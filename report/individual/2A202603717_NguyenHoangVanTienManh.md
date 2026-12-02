# Báo cáo cá nhân — Lab 18

## 1. Thông tin

- Họ và tên: Nguyễn Hoàng Văn Tiến Mạnh
- MSSV: 2A202603717
- Lớp: L3
- Repo bài nộp: https://github.com/nhvtmanh/K5-L3L4-Track2-DAY18-NguyenHoangVanTienManh-2A202603717-Data-Pipelines.git
- Commit được nộp: d37dcc0f5ec7a0592afd8622a89a91d1512fcc27
- Python: Python 3.14.8
- Hệ điều hành: Windows-11-10.0.22631-SP0
- Phiên bản dependency thực tế:

  | Package   | Version |
  | :-------- | :------ |
  | colorama  | 0.4.6   |
  | iniconfig | 2.3.1   |
  | packaging | 26.4    |
  | pip       | 26.2.1  |
  | pluggy    | 1.7.0   |
  | Pygments  | 2.21.0  |
  | pytest    | 8.4.2   |

## 2. Tóm tắt cách làm

Luồng xử lý dữ liệu:

- Log-based CDC đọc WAL để thu thập các thay đổi INSERT, UPDATE, DELETE và Tombstone.
- Transactional Outbox đảm bảo dữ liệu nghiệp vụ và event được ghi trong cùng một transaction.
- Kafka định tuyến event theo aggregateid để duy trì thứ tự sự kiện của cùng một vận đơn.
- Consumer xử lý dữ liệu vào Sink trước khi commit offset, áp dụng cơ chế At-least-once Delivery.

Bốn lượt đối chứng Crash/Replay:

| Kịch bản            | Mục đích                                          |
| :------------------ | :------------------------------------------------ |
| Golden Run          | Tạo kết quả tham chiếu với Merge Sink không crash |
| Merge Crash/Replay  | Kiểm chứng tính Idempotency và bảo toàn dữ liệu   |
| Append Baseline     | Xác định kết quả Append Sink khi không crash      |
| Append Crash/Replay | Đo số bản ghi dư thừa và sai lệch do replay       |

Các checkpoint đã hoàn thành:

| Checkpoint | Nội dung                  | Kết quả  |
| :--------- | :------------------------ | :------- |
| CP1        | Delete Visibility         | 2/2 PASS |
| CP2        | Transactional Outbox      | 3/3 PASS |
| CP3        | Crash-and-Replay Proof    | 2/2 PASS |
| CP4        | Replication Slot Hygiene  | 1/1 PASS |
| CP5        | Schema Evolution BACKWARD | 2/2 PASS |

Giới hạn mô phỏng: Bài lab sử dụng SQLite để mô phỏng PostgreSQL, bảng wal_log để mô phỏng WAL, LocalKafkaBroker để mô phỏng Kafka và LocalSchemaRegistry để kiểm tra tương thích schema. Các milestone chứng minh nguyên lý xử lý và tính nhất quán dữ liệu trong môi trường cục bộ, chưa kiểm chứng hiệu năng, khả năng mở rộng hay khả năng chịu lỗi của hệ thống phân tán trong production.

## 3. Kết quả và bằng chứng

Mã triển khai nằm trong [template.py](../../lab/src/template.py). Từ thư mục gốc, các lệnh kiểm tra tương ứng với hai bộ test là:

```powershell
python lab/tools/test_lab.py lab/tests/autograder -q
python lab/tools/test_lab.py lab/tests/test_edge_cases.py lab/tests/test_frozen.py -q
```

[Log core](../../lab/results/pytest-core.txt) ghi 10 test đạt trong 0,03 giây. [Log edge và FROZEN](../../lab/results/pytest-edge.txt) ghi 18 test đạt trong 1,44 giây.

### M1 — Delete Visibility

Snapshot batch không có vận đơn đã xóa `LX-DEL-001` và bỏ lỡ trạng thái `DELIVERY_FAILED`. CDC ghi một delete của `LX-DEL-001` tại LSN 14 với `op=d` và `after=null`, rồi một tombstone cùng key với `value=null`. Chuỗi trạng thái của `LX-HOP-001` trong CDC là `CREATED → IN_TRANSIT → DELIVERY_FAILED → COD_COLLECTED`. Snapshot cuối chỉ phản ánh trạng thái còn tồn tại tại thời điểm đọc.

Kiểm tra bằng `python lab/tools/test_lab.py lab/tests/autograder -k m1 -v`. Hai test M1 thuộc [log core](../../lab/results/pytest-core.txt).

### M2 — Transactional Outbox

Khi commit thành công, có một order và một outbox event. Khi tiêm lỗi sau bước ghi order, giao dịch rollback và cả hai bảng đều rỗng. Các event cùng `aggregateid=LX-KEY-99` vào cùng partition của topic `logix.outbox.event.Shipment`. Kiểm tra trực tiếp event đầu cho thấy key là `LX-KEY-99`, partition là 4 và headers gồm `event_id=evt-1` và `event_type=ShipmentCREATED`. Hai header lấy giá trị từ `id` và `type` của bản ghi outbox.

Kiểm tra bằng `python lab/tools/test_lab.py lab/tests/autograder -k m2 -v`. Ba test M2 thuộc [log core](../../lab/results/pytest-core.txt). Giá trị headers được quan sát từ lời gọi trực tiếp `route_outbox_event`.

### M3 — Crash-and-Replay Proof

Kết quả trả về từ `run_crash_and_replay_proof(crash_after_n=4)`:

| Lượt chạy                  | Số dòng | Tổng COD (đồng) | SHA-256                                                            |
| -------------------------- | ------: | --------------: | ------------------------------------------------------------------ |
| Golden, merge không crash  |       5 |       2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Merge sau crash và replay  |       5 |       2.650.000 | `f5f296713454475e004e49ab7498628792136ceb80a7d33386b326610398fa56` |
| Append không crash         |      12 |       7.850.000 | `36500a95a427a657bf933683aac3d732066c0058c726718eccfc95d3eb9b17a9` |
| Append sau crash và replay |      16 |      10.900.000 | `dee53df504e0ee3aac0a9cf1693b59cbd8e6546148a0b3c4fa2dfb324e94b65b` |

Merge sau replay khớp golden trên cả ba chỉ số. Append không crash đã nhiều hơn golden 7 dòng và 5.200.000 đồng vì sink giữ các bản ghi theo sự kiện. Replay bốn thông điệp làm append tăng thêm **4 dòng và 3.050.000 đồng** so với append không crash.

Kiểm tra bằng `python lab/tools/test_lab.py lab/tests/autograder -k m3 -v`. Xem hai test M3 trong [log core](../../lab/results/pytest-core.txt) và các test replay trong [log edge](../../lab/results/pytest-edge.txt).

### M4 — Replication Slot Hygiene

Với 12 lượt ghi phát sinh trong khi connector tạm dừng, WAL lag tăng lên **50.918 byte**, vượt ngưỡng **32.768 byte** và kích hoạt cảnh báo. Heartbeat đưa lag về **0 byte**. Sau khi drop slot và reclaim, retained WAL còn **0 byte**.

Kiểm tra bằng `python lab/tools/test_lab.py lab/tests/autograder -k m4 -v`. Test M4 thuộc [log core](../../lab/results/pytest-core.txt).

### M5 — Schema Evolution BACKWARD

| Schema | Kết quả             | Lý do                                                               |
| ------ | ------------------- | ------------------------------------------------------------------- |
| v1     | Đăng ký phiên bản 1 | Schema ban đầu                                                      |
| v2     | Đăng ký phiên bản 2 | Trường mới có giá trị mặc định                                      |
| v3     | Từ chối             | Trường bắt buộc mới `customs_clearance_code` thiếu giá trị mặc định |
| v4     | Từ chối             | Kiểu của `cod_amount_vnd` đổi từ `int` sang `string`                |

Hai lần từ chối đều trả về `registered_version=None`. Kiểm tra bằng `python lab/tools/test_lab.py lab/tests/autograder -k m5 -v`. Hai test M5 thuộc [log core](../../lab/results/pytest-core.txt).

### Tham khảo Docker/dbt (tùy chọn, không cộng điểm)

Phạm vi bằng chứng của báo cáo này là bài lab cục bộ M1–M5. Phần thực hành Docker/dbt được bỏ qua trong báo cáo.

## 4. Quyết định kỹ thuật

Dùng Merge Sink cho bảng trạng thái vận đơn và chỉ commit offset sau khi xử lý sink. Đầu vào là thông điệp CDC có khóa vận đơn và LSN. Sink dùng khóa để cập nhật hoặc xóa trạng thái hiện hành và dùng LSN để chặn sự kiện cũ. Nếu tiến trình crash sau khi ghi sink nhưng trước khi commit offset, thông điệp có thể được đọc lại. Kết quả M3 cho thấy trạng thái cuối của Merge Sink giữ nguyên qua replay.

Đổi lại, merge cần lưu trạng thái theo khóa và thông tin LSN, kể cả dấu mốc của bản ghi đã xóa để tránh hồi sinh bằng sự kiện cũ. Append giữ được các bản ghi theo sự kiện với thao tác ghi đơn giản hơn, nhưng cần xử lý bản ghi lặp khi dùng để tính trạng thái hoặc tổng COD hiện hành. Bài lab kiểm chứng hành vi này bằng SQLite và broker cục bộ. Trong production, cơ chế commit offset và cập nhật idempotent cần được kiểm chứng trên connector, broker và sink thực tế.

## 5. Khó khăn và cách xử lý

M3 có hai nguồn chênh lệch cần tách riêng. Khi tái hiện bằng `run_crash_and_replay_proof(crash_after_n=4)`, append đã có 12 dòng ngay cả khi không crash. Đối chiếu lượt append có replay với append baseline cho thấy replay chỉ tăng thêm 4 dòng. Hai lượt merge dùng để kiểm tra tính nhất quán của trạng thái cuối, hai lượt append dùng để đo phần tăng do replay.

Hai log hiện có đều ghi các lượt chạy thành công. Chưa có bằng chứng trong các log này để mô tả một lỗi phát triển thực tế từng xảy ra, bản sửa và lần chạy kiểm tra lại.

## 6. Tự đánh giá và sử dụng AI

| Checkpoint | Rubric | Đối chiếu bằng chứng                                                         |
| ---------- | -----: | ---------------------------------------------------------------------------- |
| CP1        |     15 | Hai test core và chuỗi CDC quan sát được ở M1                                |
| CP2        |     20 | Ba test core về commit, rollback và routing. Headers kiểm tra trực tiếp ở M2 |
| CP3        |     35 | Hai test core, test replay trong bộ edge và đủ bốn lượt đối chứng ở M3       |
| CP4        |     15 | Một test core và số liệu lag, heartbeat, reclaim ở M4                        |
| CP5        |     15 | Hai test core và kết quả thử đủ bốn schema ở M5                              |

Dùng ChatGPT để giải thích khái niệm quan trọng CDC, WAL, Kafka, Transactional Outbox, Idempotency và Schema Evolution. Gợi ý implementation cho các hàm chính.

## 7. Tài liệu tham khảo

Các nguồn dùng để đối chiếu nội dung gồm [hướng dẫn học viên](../../docs/student_guide.md), [checkpoints](../../docs/CHECKPOINTS.md), [rubric](../../docs/RUBRIC.md) và [hướng dẫn nộp bài](../../docs/SUBMISSION.md). Số liệu được lấy từ mã, test và log trong repo như dẫn ở mục 3.
