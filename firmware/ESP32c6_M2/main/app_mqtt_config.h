#ifndef APP_MQTT_CONFIG_H
#define APP_MQTT_CONFIG_H

#include <stdint.h>
#include <stdbool.h>
#ifdef __cplusplus
extern "C" {
#endif

// =========================================================================
// CHỈ CẦN SỬA GIÁ TRỊ NÀY (0, 1 HOẶC 2) ĐỂ ĐỔI QOS CHO TOÀN BỘ HỆ THỐNG MQTT
// =========================================================================
#define G07_MQTT_QOS    1

typedef enum { VAL_DOUBLE, VAL_INT, VAL_STRING } val_type_t;

// Các hàm nền tảng & đóng gói JSON 6 trường dùng chung cho cả CoAP và MQTT
void g07_init_boot_counter(void);
void g07_init_sntp_sync(void);
int64_t g07_get_now_ms(void);
uint32_t g07_next_seq(void);
void g07_set_run_id(const char *new_run);
char* g07_build_uniform_payload(uint32_t seq, int64_t ts, val_type_t type,
                                double d_val, int i_val, const char *s_val);

// Hàm đổi QoS động lúc chạy (tùy chọn gọi từ main.c nếu không muốn sửa file .h)
void g07_set_mqtt_qos(int qos);

// Các hàm hệ thống MQTT
void start_g07_mqtt_system(void);
void send_sensor_telemetry(double temp_value);

// Bổ sung cho bộ điều phối đa thí nghiệm E1-E6 (giữ nguyên toàn bộ hàm cũ ở trên)
int send_sensor_telemetry_ex(double temp_value);
bool g07_mqtt_is_drained(void);
void g07_set_payload_padding(int pad_bytes);
void g07_reset_mqtt_counters(void);
void g07_get_mqtt_counters(uint32_t *ack_cnt, uint32_t *fail_cnt);

#ifdef __cplusplus
}
#endif

#endif // APP_MQTT_CONFIG_H