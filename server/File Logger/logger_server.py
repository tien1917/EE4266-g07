#!/usr/bin/env python3
"""
Server MQTT Raw Logger - Nhóm g07 (EE4266)
Yêu cầu: Subscribe QoS 2, Clean Session = 0, Client ID cố định, kiểm tra SUBACK,
ghi log thô mọi lần nhận trước khi lọc: t_recv, topic, qos, dup, retain, payload.
"""

import csv
import os
import time
import paho.mqtt.client as mqtt

# =========================================================================
# 1. CẤU HÌNH KẾT NỐI BROKER (WINDOWS SERVER)
# =========================================================================
BROKER_IP       = "192.168.100.2"      # Hoặc "127.0.0.1" nếu chạy cùng máy Broker
BROKER_PORT     = 1883
MQTT_USER       = "group7"
MQTT_PASS       = "1234567"

FIXED_CLIENT_ID = "server-logger-g07"  # Client ID cố định bắt buộc khi Clean Session = 0
SUBSCRIBE_TOPIC = "ee4266/g07/#"       # Nhận toàn bộ 4 topic của nhóm g07
SUBSCRIBE_QOS   = 2                    # Yêu cầu Subscribe ở mức QoS 2

RAW_LOG_FILE    = "raw_mqtt_log.csv"   # Tập dữ liệu thô chưa qua bất kỳ bước lọc nào

# Mở file CSV ở chế độ nối tiếp (append), không đệm để lưu ngay từng gói
file_exists = os.path.exists(RAW_LOG_FILE) and os.path.getsize(RAW_LOG_FILE) > 0
csv_file = open(RAW_LOG_FILE, mode="a", newline="", encoding="utf-8")
csv_writer = csv.writer(csv_file)

if not file_exists:
    csv_writer.writerow(["t_recv", "topic", "qos", "dup", "retain", "payload"])
    csv_file.flush()


# =========================================================================
# 2. CÁC HÀM XỬ LÝ SỰ KIỆN MQTT
# =========================================================================
def on_connect(client, userdata, flags, rc):
    if rc == 0:
        session_present = flags.get("session present", 0)
        print(f"[CONNECT OK] Da ket noi Broker {BROKER_IP}:{BROKER_PORT} | "
              f"ClientID='{FIXED_CLIENT_ID}' | CleanSession=0 | SessionPresent={session_present}")
        # Gửi gói SUBSCRIBE với QoS = 2
        res, mid = client.subscribe(SUBSCRIBE_TOPIC, qos=SUBSCRIBE_QOS)
        print(f"[SUBSCRIBE] Da gui yeu cau dang ky '{SUBSCRIBE_TOPIC}' voi QoS={SUBSCRIBE_QOS} (MID={mid})")
    else:
        print(f"[CONNECT ERR] Ket noi that bai, ma loi rc={rc}")


def on_subscribe(client, userdata, mid, granted_qos):
    """Kiểm tra mức QoS thực tế mà Mosquitto Broker cấp trong gói SUBACK."""
    granted_list = list(granted_qos)
    print(f"[SUBACK] Broker phan hoi MID={mid} -> QoS duoc cap = {granted_list}")
    if SUBSCRIBE_QOS in granted_list:
        print(f"[SUBACK OK] Xac nhan Broker da cap dung QoS {SUBSCRIBE_QOS}!")
    else:
        print(f"[SUBACK WARN] Canh bao: Broker chi cap QoS {granted_list} (thap hon QoS {SUBSCRIBE_QOS})!")


def on_message(client, userdata, msg):
    """Ghi log thô MỌI lần nhận ngay lập tức, tuyệt đối không lọc trùng tại đây."""
    t_recv_ms = int(time.time() * 1000)
    topic = msg.topic
    qos = msg.qos
    dup = int(msg.dup)          # 1 nếu là gói truyền lại (DUP=1), 0 nếu gửi lần đầu
    retain = int(msg.retain)    # 1 nếu là bản tin lưu giữ (RETAIN=1), 0 nếu bản tin thường
    payload_str = msg.payload.decode("utf-8", errors="replace")

    # 1. Ghi thẳng ra file log thô
    csv_writer.writerow([t_recv_ms, topic, qos, dup, retain, payload_str])
    csv_file.flush()

    # 2. In ra màn hình theo dõi trực tiếp
    print(f"[{t_recv_ms}] topic={topic} | QoS={qos} | DUP={dup} | RETAIN={retain} | payload={payload_str}")


def on_disconnect(client, userdata, rc):
    print(f"[DISCONNECT] Ngat ket noi khoi Broker (rc={rc})")


# =========================================================================
# 3. KHỞI TẠO CLIENT VỚI CLEAN SESSION = 0 & CHẠY VÒNG LẶP
# =========================================================================
def main():
    # Bắt buộc dùng MQTTv311 để hỗ trợ tham số clean_session=False (Clean Session = 0)
    try:
        client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION1,
            client_id=FIXED_CLIENT_ID,
            clean_session=False,
            protocol=mqtt.MQTTv311
        )
    except AttributeError:
        client = mqtt.Client(
            client_id=FIXED_CLIENT_ID,
            clean_session=False,
            protocol=mqtt.MQTTv311
        )

    client.username_pw_set(MQTT_USER, MQTT_PASS)
    client.on_connect = on_connect
    client.on_subscribe = on_subscribe
    client.on_message = on_message
    client.on_disconnect = on_disconnect

    print(f"Dang khoi dong Server Logger (Luu log tho tai: {RAW_LOG_FILE})...")
    client.connect(BROKER_IP, BROKER_PORT, keepalive=60)

    try:
        client.loop_forever()
    except KeyboardInterrupt:
        print("\nDang dung Server Logger...")
    finally:
        client.disconnect()
        csv_file.close()
        print(f"Da dong an toan file log tho: {RAW_LOG_FILE}")


if __name__ == "__main__":
    main()