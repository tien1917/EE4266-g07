#ifndef APP_MQTT_CONFIG_H
#define APP_MQTT_CONFIG_H

// Khởi chạy toàn bộ hệ thống MQTT + NVS + SNTP + LWT + 4 Topic cho nhóm g07
void start_g07_mqtt_system(void);

// Hàm gửi một mẫu dữ liệu cảm biến lên Topic sensor/temp
void send_sensor_telemetry(double temp_value);

#endif // APP_MQTT_CONFIG_H