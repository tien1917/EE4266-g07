# EE4266-g07 - Hệ thống đo lường và điều khiển IoT qua MQTT
Dự án thực hành môn **Mạng truyền thông IoT (EE4266)** – Nhóm 07.
Hệ thống thu thập dữ liệu cảm biến và điều khiển LED từ nút mạng **ESP32-C6 (`esp32-1`)**, truyền qua **Linux Gateway** (Wi-Fi Hotspot / NAT / `tc netem`) tới **Mosquitto MQTT Broker** và **Logger** trên máy chủ Windows.

---

## 1. Cấu trúc thư mục
* `firmware/`: Mã nguồn ESP32-C6 xây dựng trên nền tảng ESP-IDF (`app_mqtt_config.c`, `partitions.csv`,...).
* `gateway/`: Cấu hình định tuyến mạng, NAT và kịch bản giả lập suy hao đường truyền (`tc netem`).
* `server/`: File cấu hình `mosquitto.conf`, danh sách tài khoản xác thực và script ghi log dữ liệu.
* `experiments/`: Dữ liệu thực nghiệm theo từng kịch bản chạy (`run.json`, file `.log`, file bắt gói tin `.pcap`).
* `analysis/`: Script Python phân tích độ trễ, tỷ lệ mất gói từ `.pcap`/`.log` và xuất đồ thị.
* `docs/`: Tài liệu thiết kế kiến trúc hệ thống và báo cáo các mốc thực hành.

---

## 2. Phiên bản phần mềm sử dụng
* **Firmware & SDK:** ESP-IDF `v6.0.2`, thư viện `espressif/mqtt ^1.1.0`, `cJSON`.
* **MQTT Broker:** Eclipse Mosquitto `v2.1.4` (chạy trên Windows 10, cổng `1883`, có xác thực mật khẩu).
* **Công cụ phân tích & Mạng:** Wireshark `v4.6.10`/ `tshark`, chạy trên máy tính Gateway Linux 


---

## 3. Hướng dẫn chạy lại (Reproduce)

### Bước 3.1: Khởi động MQTT Broker (Windows Server - `192.168.100.2`)
1. Thiết lập IP tĩnh cho card Ethernet nối sang Gateway là `192.168.100.2/24`.
2. Chạy Mosquitto với file cấu hình của nhóm:
   ```powershell
   mosquitto -c server/mosquitto.conf -v
3. Mở terminal khác để chạy script Logger hoặc theo dõi bản tin:
   mosquitto_sub -h 192.168.100.2 -p 1883 -u group7 -P <mat_khau> -t "g07/#" -v

### Bước 3.2 Thiết lập địa chỉ tĩnh trên gateway (Ethernet `192.168.100.1`), (Hotspot `10.42.0.1`)

### Bước 3.3 Cáu hình topic, payload cho gói tin của Client ESP theo mục Firmware. 

## 4. Nguồn tham khảo
* Espressif Systems: ESP-IDF Programming Guide (ESP32-C6, ESP-MQTT, Wi-Fi Station & LwIP SNTP) – https://docs.espressif.com/projects/esp-idf/
* Eclipse Foundation: Eclipse Mosquitto Documentation & Configuration (mosquitto.conf) – https://mosquitto.org/man/mosquitto-conf-5.html
* OASIS Standard: MQTT Version 3.1.1 / 5.0 Specification (QoS, Retained Messages, Last Will and Testament).
* Linux Foundation: Traffic Control (tc) & Network Emulator (netem) Manual.

## Khai báo sử dụng AI
* Công cụ sử dụng: Google Gemini.
* Hỗ trợ viết code chương trình trên Esp
* Hỗ trợ đọc hiểu thông tin gói tin, giả thích phần chưa hiểu
* Cam kết của nhóm: Toàn bộ mã nguồn, cấu hình mạng và số liệu đo đạc đều được nhóm trực tiếp triển khai, kiểm thử trên phần cứng thực tế và kiểm chứng qua log hệ thống.