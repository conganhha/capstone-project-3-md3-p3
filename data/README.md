Dùng [PaySim](https://www.kaggle.com/datasets/ealaxi/paysim1) với header và thứ tự gốc. Đặt 10.000 dòng đầu vào data/paysim.csv. Từ thư mục dự án, nếu chưa có tệp thì chạy

```sh
test -f data/paysim.csv || head -n 10001 /path/to/PaySim.csv > data/paysim.csv
```

Demo dùng 1.000 dòng đầu. Test chuyển step cần 2.709 dòng. Tệp example.csv chỉ minh họa 5 dòng đầu, không đủ chạy demo. Git bỏ qua paysim.csv và .env.

## Nguồn và quyền sử dụng

Edgar Lopez-Rojas, [Synthetic Financial Datasets For Fraud Detection](https://www.kaggle.com/datasets/ealaxi/paysim1), Kaggle, ealaxi/paysim1. [Metadata của Kaggle](https://api.kaggle.com/v1/datasets/view/ealaxi/paysim1) ghi phiên bản 2, giấy phép [CC BY-SA 4.0](https://creativecommons.org/licenses/by-sa/4.0/). Không có bảo đảm về dữ liệu.

- example.csv giữ nguyên header và 5 dòng đầu của bản PaySim dùng trong bài. Chỉ cắt bớt số dòng.
- Hai tệp .audit trong evidence/ có một sự kiện mẫu mỗi tệp. Trường source giữ dòng CSV. Replay thêm mã, thời gian, nhãn và payload với tiền nhân 100. Khi thử lỗi, cứ 100 dòng thì bỏ amount khỏi payload của dòng cuối.
- Các tệp .sql.txt, business.png và báo cáo có số liệu tổng hợp, mã tài khoản mô phỏng hoặc ví dụ trích trường từ PaySim. Các biểu đồ vận hành đo quá trình chạy hệ thống.

Các trích đoạn PaySim và phần dữ liệu phái sinh được chia sẻ theo [CC BY-SA 4.0](https://creativecommons.org/licenses/by-sa/4.0/legalcode.en). Khi chia sẻ lại, giữ ghi công, liên kết nguồn và giấy phép, nêu thay đổi và áp dụng cùng giấy phép cho phần chuyển thể. Không áp đặt hạn chế bổ sung. Thông báo này chỉ áp dụng cho dữ liệu PaySim và phần chuyển thể từ dữ liệu.

Trích dẫn theo yêu cầu của tác giả

E. A. Lopez-Rojas, A. Elmir và S. Axelsson (2016). *PaySim: A financial mobile money simulator for fraud detection*. 28th European Modeling and Simulation Symposium (EMSS), Larnaca, Cyprus.
