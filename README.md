# P3 · Giám sát giao dịch thanh toán

Phát lại PaySim qua Kafka, tính KPI theo phút và kiểm tra dữ liệu sau khi dừng consumer. [Báo cáo 7 trang](Bao-cao-P3.pdf) có sơ đồ ở trang 2, dashboard ở trang 4 và 6.

## Chạy trên máy

Dùng Docker Compose v2. Chạy lệnh tại thư mục có compose.yaml. Chuẩn bị [CSV PaySim](data/README.md). Trên máy mới, tạo .env rồi đặt CH_PASSWORD riêng trước khi khởi tạo. Giữ nguyên .env nếu đã có volume.

```sh
test -f .env || cp .env.example .env
```

Sau khi đặt mật khẩu, chạy

```sh
docker compose up -d --build
docker compose ps -a
docker compose exec -T web python -m unittest discover -s tests -v
```

Kafka, storage và ch cần đạt healthy. permissions và init chạy một lần, mã thoát 0. Nếu đã có đủ image, có thể dùng `docker compose up -d --no-build --pull never`. Dừng bằng `docker compose stop`. Chỉ dùng trong môi trường lab cục bộ.

## Demo

1. Mở [dashboard giao dịch](http://localhost:18501) và [Grafana](http://localhost:13000/d/paysim). Phát 120 dòng trong khoảng 12 giây.

```sh
docker compose exec -T web python pipeline.py replay --run "demo$(date +%s)" --limit 120 --rate 10
```

2. Chọn lượt vừa phát. Khi xử lý xong, so sánh hai cửa sổ 1 phút, mỗi cửa sổ 60 giao dịch, với một cửa sổ 5 phút gồm 120 giao dịch. Tỷ trọng loại tính trên cả lượt. Top 5 xếp theo tổng tiền của tài khoản nguồn trong cửa sổ mới nhất.
3. Chạy `./demo.sh` khi không có lượt phát khác. Script gửi 1.000 dòng ở 40 sự kiện/giây, bỏ amount mỗi dòng thứ 100, dừng rồi khởi động lại hot. Theo dõi lag hai nhóm và tốc độ xử lý. Script chờ cả hai nhóm hết lag rồi chạy audit và 6 truy vấn trong reports.sql.
4. Đọc các tệp cùng mã lượt trong evidence/. Để kiểm tra lại trên máy còn dữ liệu của lượt đó, thay mã trong lệnh sau.

```sh
docker compose exec -T web python audit.py test1798215664
docker compose exec -T web python audit.py test1798215664 --sql
```

Audit dùng đúng kịch bản 1.000 dòng, --bad 100 và quét cả bucket cùng hai topic đầu ra. Tùy chọn --sql dùng được với lượt khác.

## Cách tính

- Mỗi step tương ứng một giờ giả lập. Trong một step, mỗi dòng cách nhau một giây, tối đa giây 3.599. --rate điều chỉnh số dòng gửi mỗi giây thực. event_id dựa vào số dòng nên cần giữ thứ tự CSV và dùng run mới mỗi lần phát.
- transaction-events có khóa nameOrig. Nhóm hot cập nhật SQLite theo event_time, gửi cảnh báo vào risk-alerts và lỗi vào dead-letter-events. Nhóm history lưu JSONL trên SeaweedFS qua API S3, đọc lại để nạp ClickHouse.
- LARGE xét giá trị từ một triệu, DRAIN xét chuyển hoặc rút hết số dư dương, OVER xét khoản chi vượt số dư đầu kỳ. rules chỉ đọc payload. SQL dùng isFraud để đánh giá sau khi đã tính cảnh báo.
- Prometheus lấy mẫu /metrics mỗi giây. Grafana hiển thị lag theo nhóm và tốc độ ghi giao dịch hợp lệ trong 5 giây. p3_freshness_seconds là số giây từ producer_time mới nhất trong các giao dịch hợp lệ đã ghi vào SQLite, tính chung mọi lượt. Chỉ có số đo sau lần ghi hợp lệ đầu tiên của phiên bản mới. Khi ngừng phát, chỉ số này vẫn tăng dù lag bằng 0.

## Kết quả

Ảnh và bảng trong báo cáo dùng lượt test1798100909. Lượt kiểm tra lại [test1798215664](evidence/test1798215664.audit) có [lag hot](evidence/test1798215664.log) 0 → 530 → 0 tại ba lần đo. Cả hai lượt có 990 giao dịch hợp lệ, 10 lỗi, 520 cảnh báo. Tệp .metrics.json lưu kết quả truy vấn Prometheus cách nhau 2 giây cho 5 biểu đồ của lượt sau. Ảnh Grafana cũ chưa có freshness.

SQLite chặn trùng theo (run, eid). ClickHouse FINAL gộp các dòng cùng khóa. Số dòng trước FINAL chỉ phản ánh thời điểm kiểm tra vì ClickHouse có thể đã gộp dữ liệu. Gửi Kafka và ghi SQLite không nguyên tử. Sự cố giữa hai thao tác có thể tạo cảnh báo lặp.

[Grafana khi chạy lại](evidence/test1798215664.grafana.png) dùng giờ UTC+7. Lag hot đạt 1.000 sau lần đo 530. Log hot chỉ ghi các lô của lượt này sau khi khởi động lại. Vì vậy lần thử xác nhận xử lý được phần tồn, chưa kiểm tra tình huống dừng đúng giữa lúc gửi cảnh báo và commit. Đường freshness bắt đầu khi hot ghi được dữ liệu mới.

## Nguồn dữ liệu

Mẫu 5 dòng và phần dữ liệu PaySim trong bằng chứng, báo cáo lấy từ [Synthetic Financial Datasets For Fraud Detection](https://www.kaggle.com/datasets/ealaxi/paysim1) của Edgar Lopez-Rojas, [CC BY-SA 4.0](https://creativecommons.org/licenses/by-sa/4.0/). Xem [cách tự tải CSV, trích dẫn và các thay đổi](data/README.md).
