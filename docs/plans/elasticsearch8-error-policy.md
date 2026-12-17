# Ma trận lỗi và lộ trình DLQ cho Elasticsearch 8

## Mục tiêu

Phân loại lỗi của `flink-sql-connector-elasticsearch8` thành retry, fatal, DLQ hoặc ignore. Lộ trình này mở rộng cơ chế DLQ hiện có mà không làm mất dữ liệu khi Elasticsearch hoặc Kafka gặp sự cố.

Kế hoạch áp dụng cho repo `flink-connector-elasticsearch`, module `flink-connector-elasticsearch8`. File này được lưu trong repo `flink-sql-runner` do đó là workspace hiện được phép ghi.

## Nguyên tắc xử lý

| Hành động | Ý nghĩa |
|---|---|
| `RETRY` | Giữ bản ghi trong Flink và thử lại theo retry policy. Không ghi DLQ. |
| `DLQ` | Gửi bản ghi cùng thông tin lỗi vào Kafka DLQ. Chỉ xác nhận xử lý sau Kafka ACK. |
| `FATAL` | Làm writer hoặc job thất bại. Dùng cho lỗi cấu hình, lỗi không phân loại được và lỗi hạ tầng sau khi hết retry. |
| `IGNORE` | Xác nhận theo policy đã cấu hình. Chỉ áp dụng cho trường hợp có semantics rõ, hiện gồm version conflict nếu dùng `IGNORE`. |

Quy tắc ưu tiên là lỗi hạ tầng được retry, lỗi dữ liệu xác định được gửi DLQ, lỗi cấu hình làm job thất bại. Nếu không xác định được nguyên nhân hoặc không thể giữ lại payload gốc thì chọn `FATAL`.

## Ma trận lỗi

| Giai đoạn | Ví dụ | Hành động | Điều kiện và ghi chú |
|---|---|---|---|
| Cấu hình connector | Thiếu `bootstrap.servers`, thiếu topic DLQ, `value-field` không tồn tại hoặc sai kiểu | `FATAL` lúc tạo sink | Không có bản ghi cụ thể để gửi DLQ. Xác thực ở factory. |
| Chuyển đổi schema | Schema vật lý không khớp kiểu runtime, giá trị không đổi được sang kiểu ES | `DLQ` sau khi hỗ trợ giữ `RowData` gốc | Chỉ DLQ lỗi theo từng bản ghi. Lỗi schema dùng chung cho cả luồng phải làm job thất bại để tránh DLQ hàng loạt. |
| Chuyển đổi operation | Không tạo được index, id hoặc bulk operation từ một bản ghi | `DLQ` sau khi giữ được payload gốc | Nếu lỗi do cấu hình chung hoặc thiếu metadata bắt buộc cho toàn bộ sink thì `FATAL`. |
| SQL hoặc UDF trước sink | UDF ném exception, biểu thức SQL không tạo được row | Ngoài phạm vi connector sink | Record có thể không tới sink. Cần xử lý ở pipeline hoặc operator phát sinh lỗi. |
| Kết nối Elasticsearch | Connection refused, reset, no route, socket timeout | `RETRY`, sau đó `FATAL` khi hết retry | Không DLQ. Elasticsearch chưa nhận hoặc chưa xác nhận ghi. |
| TLS, xác thực và cấu hình kết nối | Sai chứng chỉ, handshake TLS lỗi, HTTP 401 hoặc 403 | `FATAL` | Không retry vô hạn và không DLQ. Có thể cấu hình credential hoặc certificate đúng rồi khởi chạy lại job. |
| HTTP 408 | Request timeout | `RETRY`, sau đó `FATAL` khi hết retry | Kết quả ghi có thể chưa rõ. Retry theo semantics của operation và idempotency của ES. |
| HTTP 429 | Throttle hoặc quá tải | `RETRY`, sau đó `FATAL` khi hết retry | Tôn trọng `Retry-After` nếu client cung cấp. Không DLQ lỗi quá tải. |
| HTTP 500, 502, 503, 504 | Lỗi ES hoặc gateway tạm thời | `RETRY`, sau đó `FATAL` khi hết retry | Không DLQ. Xem xét error type trước khi retry nếu response chỉ ra lỗi dữ liệu xác định. |
| HTTP 400, lỗi parse hoặc mapping theo allowlist hiện tại | `mapper_parsing_exception`, `document_parsing_exception`, `strict_dynamic_mapping_exception`, `parse_exception`, `json_parse_exception`, `script_exception` | `DLQ` nếu bật; nếu không thì `FATAL` | Đây là nhóm DLQ đang được hỗ trợ. Mở rộng allowlist bằng test cho từng error type. |
| HTTP 400, error type chưa biết | Lỗi request không nằm trong allowlist | `FATAL` | Không tự động DLQ cho tới khi xác minh đó là lỗi riêng của bản ghi. |
| HTTP 404 | Index không tồn tại hoặc update không tìm thấy document | Mặc định `FATAL` | Phân biệt index/config lỗi với document-level lỗi trước khi thêm policy DLQ. |
| HTTP 409 | Version conflict | `IGNORE` nếu cấu hình hiện tại yêu cầu; nếu không thì theo policy hiện có và `FATAL` mặc định | Không đổi semantics hiện tại trong bước đầu. Kiểm tra riêng `index`, `create` và `update`. |
| HTTP 413 | Entity hoặc bulk quá lớn | `DLQ` chỉ khi xác định được item gây lỗi và giữ được payload; nếu không thì `FATAL` | Có thể cần tách bulk để tìm item lớn. Không DLQ cả bulk nếu có item hợp lệ. |
| Response bulk thiếu item hoặc không khớp số request | Response sai cấu trúc hoặc client protocol lỗi | `FATAL` | Không đủ căn cứ ghép response với đúng bản ghi. |
| Publish Kafka DLQ | Broker tạm ngưng, timeout, quota hoặc auth lỗi | Retry publish có giới hạn nếu producer hỗ trợ; sau đó `FATAL` | Không xác nhận bản ghi trước Kafka ACK. Không gửi lỗi publish DLQ vào chính DLQ đó. |
| Restart sau Kafka ACK nhưng trước checkpoint | Flink phát lại bản ghi và gửi DLQ lần nữa | Gửi lại với khóa ổn định; consumer hoặc storage khử trùng | Kafka ACK không đồng nghĩa checkpoint Flink đã hoàn tất. At-least-once có thể tạo duplicate. |

### Quy tắc khi có nhiều lỗi trong cùng bulk

Phân loại từng item theo response tương ứng. Retry item tạm thời, gửi item dữ liệu lỗi vào DLQ, và chỉ hoàn tất request sau khi các nhánh retry hoặc DLQ đạt kết quả cuối. Nếu một item có lỗi fatal hoặc không thể ghép response, làm writer thất bại.

### Quy tắc cho `value-field`

Giữ hành vi hiện tại khi không cấu hình `value-field`: gửi document đầy đủ. Khi cấu hình, trường phải là physical `STRING`. Nếu trường thiếu hoặc giá trị không phải `STRING` hay `null`, xử lý theo policy đã chốt và không bỏ im lặng record. Lỗi khai báo schema được phát hiện lúc tạo sink; lỗi giá trị runtime được xử lý theo bản ghi.

## Lộ trình triển khai

Các mã `ES8-ERR-01` đến `ES8-ERR-04` là nhãn đề xuất để theo dõi thay đổi. Mỗi phần có thể phát hành và kiểm chứng độc lập theo thứ tự dependency bên dưới.

Thứ tự phụ thuộc là `ES8-ERR-01`, sau đó `ES8-ERR-02`, tiếp theo `ES8-ERR-03`, cuối cùng `ES8-ERR-04`.

Tất cả thay đổi mã bên dưới thuộc repo `flink-connector-elasticsearch`, không thuộc repo đang mở. Tệp này chỉ đề xuất đường dẫn. Chưa có thay đổi mã nào được thực hiện.

Các phần thay đổi hành vi đều cần review trước khi merge. Không có phần nào độc lập với phần trước trong lộ trình này.

### ES8-ERR-01: Chốt policy và classifier

**Phụ thuộc:** không có.

**Thay đổi:** đưa quyết định lỗi vào classifier thuần, với stage, error category và disposition rõ ràng. Giữ nguyên các option DLQ và semantics version conflict hiện có. Thu hẹp nhận diện lỗi transport để lỗi TLS, auth và cấu hình không bị retry như lỗi kết nối tạm thời.

**File dự kiến:**

- `flink-connector-elasticsearch8/src/main/java/org/apache/flink/connector/elasticsearch/sink/Elasticsearch8AsyncWriter.java`
- File mới hoặc hiện có cho error classifier và kiểu kết quả phân loại.
- `flink-connector-elasticsearch8/src/test/java/org/apache/flink/connector/elasticsearch/sink/Elasticsearch8AsyncWriterTest.java`

**Kiểm chứng:**

- Unit: kiểm tra từng nhánh trong ma trận transport, HTTP status, allowlist, 409 và lỗi chưa biết.
- Live: tắt Elasticsearch rồi xác nhận connector retry, không ghi DLQ, sau đó job thất bại khi hết retry.
- Hiệu năng: đo throughput và retry latency trên cùng workload trước và sau thay đổi. Không chấp nhận throughput giảm quá 5 phần trăm hoặc tăng p99 latency quá 10 phần trăm khi không có lỗi. Đo baseline trước khi thay đổi.

### ES8-ERR-02: DLQ cho lỗi convert trong connector

**Phụ thuộc:** `ES8-ERR-01`.

**Thay đổi:** giữ snapshot của `RowData` trước khi convert. Khi lỗi convert riêng một record, tạo kết quả lỗi có payload gốc để publisher gửi DLQ. Lỗi cấu hình hoặc lỗi schema ảnh hưởng toàn sink vẫn làm job thất bại.

**File dự kiến:**

- `flink-connector-elasticsearch8/src/main/java/org/apache/flink/connector/elasticsearch/table/RowDataElementConverter.java`
- `flink-connector-elasticsearch8/src/main/java/org/apache/flink/connector/elasticsearch/sink/Elasticsearch8AsyncWriter.java`
- `flink-connector-elasticsearch8/src/main/java/org/apache/flink/connector/elasticsearch/sink/KafkaDlqPublisher.java`
- Test converter, writer và publisher trong `flink-connector-elasticsearch8/src/test/java/`

**Kiểm chứng:**

- Unit: tạo một record convert được và một record lỗi; xác nhận record lỗi vào DLQ cùng payload ban đầu.
- Live: chạy sink với record gây lỗi convert rồi xác nhận Kafka nhận đúng một message lỗi và record đó không làm mất các record hợp lệ.
- Hiệu năng: so sánh throughput và cấp phát bộ nhớ khi snapshot được bật. Đo baseline trước; chấp nhận snapshot chỉ khi overhead throughput dưới 5 phần trăm trên workload đại diện.

### ES8-ERR-03: Hợp đồng DLQ và xử lý duplicate

**Phụ thuộc:** `ES8-ERR-02`.

**Thay đổi:** chuẩn hóa payload có version, stage, operation, index/id, error type, status, reason, timestamp, payload gốc và khóa ổn định. Xác định semantics cho `value-field`, update script, delete, giá trị null và lỗi thiếu trường. Tài liệu hóa cách redrive và cách consumer khử trùng.

**File dự kiến:**

- `flink-connector-elasticsearch8/src/main/java/org/apache/flink/connector/elasticsearch/sink/KafkaDlqPublisher.java`
- `flink-connector-elasticsearch8/src/main/java/org/apache/flink/connector/elasticsearch/table/Elasticsearch8ConnectorOptions.java`
- `flink-connector-elasticsearch8/src/main/java/org/apache/flink/connector/elasticsearch/table/Elasticsearch8DynamicTableFactory.java`
- Test publisher, option validation và tài liệu connector Elasticsearch 8.

**Kiểm chứng:**

- Unit: kiểm tra schema payload, khóa ổn định, update, delete, script-only, null và field không hợp lệ.
- Live: mô phỏng Kafka ACK trước checkpoint rồi restart job; xác nhận message phát lại có cùng khóa để consumer khử trùng.
- Hiệu năng: đo bytes mỗi DLQ record và throughput publish với payload đại diện. Ghi baseline và đặt giới hạn kích thước payload trước khi merge.

### ES8-ERR-04: Retry DLQ và kiểm thử end-to-end

**Phụ thuộc:** `ES8-ERR-03`.

**Thay đổi:** quy định retry có giới hạn cho lỗi publish DLQ. Khi retry cạn, làm job thất bại và giữ input chưa xác nhận. Hoàn thiện kiểm thử hỗn hợp bulk và Docker E2E cho Elasticsearch cùng Kafka.

**File dự kiến:**

- `flink-connector-elasticsearch8/src/main/java/org/apache/flink/connector/elasticsearch/sink/KafkaDlqPublisher.java`
- `flink-connector-elasticsearch8/src/main/java/org/apache/flink/connector/elasticsearch/sink/Elasticsearch8AsyncWriter.java`
- Test integration và Docker E2E trong `flink-connector-elasticsearch8/src/test/`

**Kiểm chứng:**

- Unit: broker lỗi thì publish retry đúng giới hạn; hết retry thì writer thất bại, không ACK input.
- Live: tắt Kafka khi có lỗi document; xác nhận job không bỏ record. Bật Kafka lại hoặc restart job theo policy, rồi xác nhận DLQ nhận record.
- Hiệu năng: đo thời gian hoàn tất bulk khi DLQ hoạt động và khi không có lỗi. Ghi baseline trước; kiểm tra không có DLQ send nào chặn callback ngoài thời gian chờ ACK được quy định.

## Ngoài phạm vi

- Bắt lỗi UDF hoặc SQL transform xảy ra trước khi record tới sink.
- Tự động redrive từ DLQ về Elasticsearch. Giai đoạn này chỉ định nghĩa payload để consumer hoặc job redrive riêng có thể dùng.
- Thay đổi semantics của version conflict hoặc thêm retry vô hạn.

## Điều kiện hoàn tất

- Mỗi lỗi trong ma trận có classifier và test hành vi tương ứng.
- Không ACK input trước khi Elasticsearch ghi thành công, lỗi được lưu DLQ, hoặc policy `IGNORE` cho phép xác nhận.
- Lỗi ES outage và lỗi publish DLQ không bị biến thành DLQ data error.
- Docker E2E xác nhận đường đi thành công, retry, DLQ và fatal trên Elasticsearch cùng Kafka thật.
- Tài liệu option mô tả rõ giới hạn DLQ và yêu cầu redrive.
