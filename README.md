# EE4266-g07 - Hệ thống đo lường và điều khiển IoT qua MQTT

Dự án thực hành môn **Mạng truyền thông IoT (EE4266)** – Nhóm 07.
Hệ thống thu thập dữ liệu cảm biến và điều khiển LED từ nút mạng **ESP32-C6 (`esp32-1`)**, truyền qua **Linux Gateway** (Wi-Fi Hotspot / NAT / `tc netem` / CoAP-MQTT Bridge) tới **Mosquitto MQTT Broker** và **Logger** trên máy chủ Windows.

## 1. Cấu trúc thư mục

* `firmware/`: Mã nguồn ESP32-C6 xây dựng trên nền tảng ESP-IDF (`main.c`, `app_mqtt_config.c`, `app_coap_test.c`, `trial_runner.c`, `partitions.csv`,...).

* `gateway/`: Mã nguồn cầu nối CoAP–MQTT (`bridge_f5.py`), kịch bản tự động chạy thực nghiệm (`run_trial.py`), cấu hình định tuyến mạng và NAT.

* `server/`: File cấu hình `mosquitto.conf`, danh sách tài khoản xác thực và script ghi log dữ liệu (`logger_server.py`).

* `experiments/`: Dữ liệu thực nghiệm theo từng kịch bản chạy (`run.json`, file `.log`, file bắt gói tin `.pcap`).

* `analysis/`: Script Python phân tích độ trễ, thời gian qua Gateway, overhead từ `.pcap`/`.log` (`evaluate_network_flows.py`) và xuất đồ thị.

* `docs/`: Tài liệu thiết kế kiến trúc hệ thống và báo cáo các mốc thực hành.

## 2. Phiên bản phần mềm sử dụng

* **Firmware & SDK:** ESP-IDF `v6.0.2`, thư viện `espressif/mqtt ^1.1.0`, `cJSON`.

* **Gateway Bridge & Automation:** Python `3.10+`, `aiocoap`, `paho-mqtt`, `pyserial`, SQLite3.

* **MQTT Broker:** Eclipse Mosquitto `v2.1.4` (chạy trên Windows 10, cổng `1883`, có xác thực mật khẩu).

* **Công cụ phân tích & Mạng:** Wireshark `v4.6.10` / `tshark` / `tcpdump`, chạy trên máy tính Gateway Linux.

## 3. Hướng dẫn chạy lại (Reproduce) — Kịch bản E1

Quy trình chuẩn bị hệ thống và chạy thực nghiệm cơ sở **E1** (không gây suy giảm đường truyền, 5 chế độ × 3 lượt lặp) với bộ mã nguồn hiện tại của nhóm (`main.c` trên ESP32-C6, `bridge_f5.py` + `run_trial.py` trên Linux Gateway, và `logger_server.py` trên Windows Server).

### Giai đoạn 1: Chuẩn bị hệ thống 1 lần trước khi đo (Pre-flight)

Thực hiện đúng thứ tự 3 thiết bị dưới đây trước khi chạy:

1. **Trên Windows Server (`192.168.100.2`):**

   * Thiết lập IP tĩnh cho card Ethernet nối sang Gateway là `192.168.100.2/24` và đảm bảo Mosquitto Broker đang chạy ở cổng `1883`:

     ```cmd
     mosquitto -c server/mosquitto.conf -v
     ```

   * Xóa hoặc đổi tên tệp `raw_mqtt_log.csv` cũ (nếu có) để tránh lẫn dữ liệu nháp, sau đó mở terminal khác chạy script ghi log:

     ```cmd
     python logger_server.py
     ```

   * **Kiểm tra:** Cửa sổ CMD hiện `[CONNECT OK]` và `[SUBACK OK] Xac nhan Broker da cap dung QoS 2!` rồi giữ nguyên cửa sổ này chạy ngầm.

2. **Trên Linux Gateway (`10.42.0.1` / `192.168.100.1`) — Terminal 1:**

   * Bật Wi-Fi Hotspot, bật chuyển tiếp gói IP, chuẩn hóa hằng số `Content-Format` sang mã chuẩn `50` (`application/json`) trong `bridge_f5.py` và khởi chạy Bridge:

     ```bash
     sudo nmcli con up hotspot
     sudo sysctl -w net.ipv4.ip_forward=1
     sed -i 's/MediaType\.APPLICATION_JSON/50/g; s/ContentFormat\.APPLICATION_JSON/50/g' ~/bridge_f5.py
     python3 ~/bridge_f5.py
     ```

   * **Kiểm tra:** Terminal 1 hiện đủ 2 dòng `[COAP SERVER] Lắng nghe 0.0.0.0:5683 (/telemetry, /time)` và `[MQTT OK] Đã kết nối Broker 192.168.100.2:1883 (QoS=1)`.

3. **Kết nối ESP32-C6 (`10.42.0.254`) vào Linux Gateway:**

   * Giữ nguyên firmware đã nạp (`#define ENABLE_AUTO_TRIAL_RUNNER 1`, không cần nạp lại code), cắm cáp USB của ESP32-C6 vào Linux Gateway và bấm nhẹ nút **RST (Reset)** vật lý trên bo mạch để chip đồng bộ lại giờ `/time` với Bridge.

   * **Kiểm tra:** Chạy `ls /dev/ttyACM* /dev/ttyUSB*` ở Terminal 2 của Gateway thấy hiện `/dev/ttyACM0`, đồng thời Terminal 1 của Bridge không báo dòng `[ERROR]` nào.

### Giai đoạn 2: Chạy thí nghiệm E1 (Terminal 2 trên Gateway)

Mỗi lệnh `run_trial.py` thực thi **1 lượt** cho các chế độ khai báo ở `--modes` (không dùng tham số `--repeats`). Dùng vòng lặp `for i in 1 2 3` để tự động lặp 3 lần cho đủ 15 lượt đo (5 chế độ × 3 lượt lặp):

* **Bài E1 — Kịch bản cơ sở (Baseline, không gây suy giảm, 200 mẫu/lượt, chu kỳ `1000 ms`):**

  ```bash
  for i in 1 2 3; do sudo python3 run_trial.py --experiment E1 --modes B-Q0 B-Q1 B-Q2 A-NON A-CON --serial-port /dev/ttyACM0; done
  ```

* **Kiểm tra:** Sau mỗi lượt (~4 phút), terminal báo hoàn tất `[STEP 8/8]` và tạo thư mục `runs/E1_<MODE>_.../` chứa đủ `run.json`, `source_esp32.log`, `wifi.pcap`, `eth.pcap`.

### Giai đoạn 3: Trích xuất & Tổng hợp số liệu đánh giá E1

Sau khi chạy xong 15 lượt của **E1**, copy tệp `raw_mqtt_log.csv` từ Windows Server sang thư mục dự án trên Linux Gateway, đảm bảo `bridge_lifecycle.csv` nằm cùng thư mục dữ liệu và chạy:

```bash
python3 analysis/evaluate_network_flows.py --runs-dir runs --server-log raw_mqtt_log.csv --experiment E1 --out-dir analysis
```

* **Kiểm tra:** Thư mục `analysis/` xuất ra các bảng `.csv` / `.xlsx` tổng hợp đầy đủ 3 nhóm chỉ số cho kịch bản **E1**: **Độ trễ E2E**, **Thời gian qua Gateway (`t_pub_submit - t_accept`)**, và **Overhead (`Bytes/mẫu`, `Packets/mẫu` trên Wi-Fi và Ethernet)**.

## 4. Nguồn tham khảo

* Espressif Systems: ESP-IDF Programming Guide (ESP32-C6, ESP-MQTT, Wi-Fi Station & LwIP SNTP) – https://docs.espressif.com/projects/esp-idf/

* Eclipse Foundation: Eclipse Mosquitto Documentation & Configuration (mosquitto.conf) – https://mosquitto.org/man/mosquitto-conf-5.html

* OASIS Standard: MQTT Version 3.1.1 / 5.0 Specification (QoS, Retained Messages, Last Will and Testament).

* RFC 7252: The Constrained Application Protocol (CoAP) – IETF.

* Linux Foundation: Traffic Control (tc) & Network Emulator (netem) Manual.

## Khai báo sử dụng AI

* Công cụ sử dụng: Google Gemini.

* Hỗ trợ viết code chương trình trên ESP32 và Gateway Bridge.

* Hỗ trợ đọc hiểu thông tin gói tin, giải thích phần chưa hiểu.

* Cam kết của nhóm: Toàn bộ mã nguồn, cấu hình mạng và số liệu đo đạc đều được nhóm trực tiếp triển khai, kiểm thử trên phần cứng thực tế và kiểm chứng qua log hệ thống.