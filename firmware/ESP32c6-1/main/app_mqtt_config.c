/**
 * @file    app_mqtt_config.c
 * @brief   Cấu hình MQTT & Đóng gói Payload JSON thống nhất (6 trường) cho ESP32-C6
 *          Đề tài: Mạng IoT EE4266 - Nhóm g07 - Thiết bị esp32-1
 *
 * ====================================================================================
 * BẢNG QUY CHUẨN 4 TOPIC & NỘI DUNG PAYLOAD TƯƠNG ỨNG (DÙNG CHUNG KHUNG JSON 6 TRƯỜNG)
 * ====================================================================================
 * Cấu trúc JSON chung: {"run":"...","dev":"esp32-1","boot":17,"seq":123,"ts":1762156800123,"v":...}
 *
 * 1. TOPIC_SENSOR: "ee4266/g07/esp32-1/sensor/temp" (Chiều: ESP32 -> Server | QoS 1 | Retain = 0)
 *    - Mục đích : Gửi dữ liệu cảm biến định kỳ lên Broker để đo One-way Latency & Packet Loss.
 *    - Payload  : {"run":"E2-L20-ACON-r2","dev":"esp32-1","boot":17,"seq":123,"ts":1762156800123,"v":27.5}
 *                 (Trong đó: 'seq' tăng dần 1, 2, 3...; 'v' là số thực giá trị cảm biến).
 *
 * 2. TOPIC_CMD_LED: "ee4266/g07/esp32-1/cmd/led" (Chiều: Server -> ESP32 | QoS 1 | Retain = 0)
 *    - Mục đích : ESP32 đăng ký nhận lệnh bật/tắt LED và nhận mã lượt chạy ('run') mới từ PC/Server.
 *    - Payload  : {"run":"E2-L20-ACON-r2","dev":"esp32-1","boot":17,"seq":5,"ts":1762156805000,"v":1}
 *                 (Trong đó: 'seq' là mã thứ tự gói lệnh; 'v' = 1 là BẬT đèn, 'v' = 0 là TẮT đèn).
 *
 * 3. TOPIC_CMD_ACK: "ee4266/g07/esp32-1/cmd/led/ack" (Chiều: ESP32 -> Server | QoS 1 | Retain = 0)
 *    - Mục đích : ESP32 phản hồi ngay sau khi thực thi xong lệnh LED để Server tính độ trễ 2 chiều (RTT).
 *    - Payload  : {"run":"E2-L20-ACON-r2","dev":"esp32-1","boot":17,"seq":5,"ts":1762156805042,"v":1}
 *                 (Trong đó: giữ nguyên 'seq': 5 của gói lệnh gốc để Server ghép cặp; 'ts' là lúc thực thi xong).
 *
 * 4. TOPIC_STATUS: "ee4266/g07/esp32-1/status" (Chiều: ESP32/Broker -> Server | QoS 1 | Retain = 1)
 *    - Mục đích : Giám sát trạng thái sống/chết của node mạng bằng cơ chế Birth & Last Will (LWT).
 *    - Payload Birth (ESP32 gửi ngay khi kết nối thành công):
 *      {"run":"IDLE","dev":"esp32-1","boot":17,"seq":0,"ts":1762156790000,"v":"online"}
 *    - Payload LWT (Broker tự động phát thay ESP32 nếu mất điện/rớt mạng quá 1.5 x KeepAlive):
 *      {"run":"IDLE","dev":"esp32-1","boot":17,"seq":0,"ts":0,"v":"offline"}
 * ====================================================================================
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdbool.h>
#include <sys/time.h>
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "nvs_flash.h"
#include "nvs.h"
#include "cJSON.h"
#include "esp_sntp.h"
#include "esp_log.h"
#include "mqtt_client.h"

static const char *TAG = "ESP32_G07";

// =========================================================================
// 1. CẤU HÌNH ĐỊNH DANH & BỘ 4 TOPIC CHUẨN (MỤC 5.2 - NHÓM G07)
// =========================================================================
#define GROUP_ID        "g07"
#define DEVICE_ID       "esp32-1"
#define BROKER_URI      "mqtt://192.168.100.2:1883"  // IP máy Windows chạy Mosquitto Broker
#define NTP_SERVER_IP   "192.168.100.1"              // IP Linux Gateway đồng bộ thời gian SNTP

// Chuỗi định tuyến 4 Topic theo chuẩn ee4266/gXX/<dev>/...
#define TOPIC_SENSOR    "ee4266/" GROUP_ID "/" DEVICE_ID "/sensor/temp"
#define TOPIC_CMD_LED   "ee4266/" GROUP_ID "/" DEVICE_ID "/cmd/led"
#define TOPIC_CMD_ACK   "ee4266/" GROUP_ID "/" DEVICE_ID "/cmd/led/ack"
#define TOPIC_STATUS    "ee4266/" GROUP_ID "/" DEVICE_ID "/status"

// =========================================================================
// 2. BIẾN TRẠNG THÁI TOÀN CỤC CHO PAYLOAD (MỤC 5.1)
// =========================================================================
static uint32_t s_boot_count = 0;       // Lưu trong Flash NVS, tăng +1 mỗi lần cấp nguồn/reset
static uint32_t s_seq_num    = 1;       // Số thứ tự gói tin cảm biến, reset về 1 mỗi khi đổi 'run'
static char     s_run_id[64] = "IDLE";  // Mã kịch bản thực nghiệm (VD: "E2-L20-ACON-r2")
static esp_mqtt_client_handle_t s_mqtt_client = NULL;

/**
 * @brief Đọc và tăng biến đếm 'boot' trong bộ nhớ Flash NVS.
 *        Giúp Server phát hiện nếu ESP32 bị sập nguồn/reset giữa chừng một lượt đo.
 */
static void init_boot_counter(void) {
    esp_err_t err = nvs_flash_init();
    if (err == ESP_ERR_NVS_NO_FREE_PAGES || err == ESP_ERR_NVS_NEW_VERSION_FOUND) {
        ESP_ERROR_CHECK(nvs_flash_erase());
        err = nvs_flash_init();
    }
    ESP_ERROR_CHECK(err);

    nvs_handle_t handle;
    if (nvs_open("storage", NVS_READWRITE, &handle) == ESP_OK) {
        nvs_get_u32(handle, "boot_cnt", &s_boot_count);
        s_boot_count++;
        nvs_set_u32(handle, "boot_cnt", s_boot_count);
        nvs_commit(handle);
        nvs_close(handle);
        ESP_LOGI(TAG, "Khoi dong lan thu (boot): %lu", s_boot_count);
    }
}

/**
 * @brief Khởi tạo SNTP để đồng bộ đồng hồ nội của ESP32 với Gateway/Server.
 *        Bắt buộc phải đồng bộ để phép trừ (ts_server - ts_esp32) tính độ trễ chính xác.
 */
static void init_sntp_sync(void) {
    esp_sntp_setoperatingmode(ESP_SNTP_OPMODE_POLL);
    esp_sntp_setservername(0, NTP_SERVER_IP);
    esp_sntp_init();
}

/**
 * @brief Lấy dấu thời gian hiện tại theo chuẩn Unix Epoch milliseconds (13 chữ số).
 */
static int64_t get_now_ms(void) {
    struct timeval tv;
    gettimeofday(&tv, NULL);
    return (int64_t)tv.tv_sec * 1000LL + (tv.tv_usec / 1000LL);
}

// =========================================================================
// 3. HÀM ĐÓNG GÓI PAYLOAD JSON 6 TRƯỜNG DÙNG CHUNG CHO MỌI TOPIC
// =========================================================================
typedef enum { VAL_DOUBLE, VAL_INT, VAL_STRING } val_type_t;

/**
 * @brief Tạo chuỗi JSON chuẩn: {"run":...,"dev":...,"boot":...,"seq":...,"ts":...,"v":...}
 * @note  Người gọi hàm này BẮT BUỘC phải gọi free() chuỗi trả về sau khi publish để tránh tràn RAM.
 */
static char* build_uniform_payload(uint32_t seq, int64_t ts, val_type_t type,
                                   double d_val, int i_val, const char *s_val) {
    cJSON *root = cJSON_CreateObject();
    if (!root) return NULL;

    // 5 trường định danh & đo lường cố định (Khóa duy nhất: run + dev + boot + seq)
    cJSON_AddStringToObject(root, "run",  s_run_id);
    cJSON_AddStringToObject(root, "dev",  DEVICE_ID);
    cJSON_AddNumberToObject(root, "boot", (double)s_boot_count);
    cJSON_AddNumberToObject(root, "seq",  (double)seq);
    cJSON_AddNumberToObject(root, "ts",   (double)ts);

    // Trường 'v' (Value) linh hoạt theo từng loại Topic:
    // - VAL_DOUBLE : Giá trị cảm biến (VD: 27.5)
    // - VAL_INT    : Trạng thái LED (1 = ON, 0 = OFF)
    // - VAL_STRING : Trạng thái kết nối ("online" hoặc "offline")
    if (type == VAL_DOUBLE)      cJSON_AddNumberToObject(root, "v", d_val);
    else if (type == VAL_INT)    cJSON_AddNumberToObject(root, "v", (double)i_val);
    else if (type == VAL_STRING) cJSON_AddStringToObject(root, "v", s_val ? s_val : "");

    // Xuất chuỗi JSON viết liền (không khoảng trắng thừa) để tối ưu kích thước gói tin
    char *json_str = cJSON_PrintUnformatted(root);
    cJSON_Delete(root);
    return json_str;
}

/**
 * @brief Gửi một mẫu dữ liệu cảm biến lên TOPIC_SENSOR (tự động tăng seq++ sau mỗi lần gửi).
 *        Gọi hàm này trong vòng lặp chính của app_main().
 */
void send_sensor_telemetry(double temp_value) {
    if (!s_mqtt_client) return;

    char *payload = build_uniform_payload(s_seq_num++, get_now_ms(), VAL_DOUBLE, temp_value, 0, NULL);
    if (payload) {
        // Gửi lên "ee4266/g07/esp32-1/sensor/temp", QoS = 1, Retain = 0
        esp_mqtt_client_publish(s_mqtt_client, TOPIC_SENSOR, payload, 0, 1, 0);
        free(payload);
    }
}

// =========================================================================
// 4. XỬ LÝ SỰ KIỆN MQTT (BIRTH, LWT, NHẬN LỆNH CMD/LED & TRẢ ACK)
// =========================================================================
static void mqtt_event_handler(void *arg, esp_event_base_t base, int32_t event_id, void *event_data) {
    esp_mqtt_event_handle_t event = event_data;

    switch ((esp_mqtt_event_id_t)event_id) {
        case MQTT_EVENT_CONNECTED: {
            ESP_LOGI(TAG, "Da ket noi Mosquitto Broker (%s)!", BROKER_URI);

            // 1. Đăng ký nhận lệnh điều khiển từ Server trên TOPIC_CMD_LED (QoS = 1)
            esp_mqtt_client_subscribe(s_mqtt_client, TOPIC_CMD_LED, 1);

            // 2. Gửi Birth Message ("online") lên TOPIC_STATUS với Retain = 1
            //    Mục đích: Ghi đè trạng thái "offline" cũ trên Broker để báo thiết bị đã sẵn sàng.
            char *online_msg = build_uniform_payload(0, get_now_ms(), VAL_STRING, 0, 0, "online");
            if (online_msg) {
                esp_mqtt_client_publish(s_mqtt_client, TOPIC_STATUS, online_msg, 0, 1, 1);
                free(online_msg);
            }
            break;
        }

        case MQTT_EVENT_DATA: {
            // Kiểm tra gói tin đến có thuộc TOPIC_CMD_LED ("ee4266/g07/esp32-1/cmd/led") không
            if (strncmp(event->topic, TOPIC_CMD_LED, event->topic_len) == 0) {
                char *rx = strndup(event->data, event->data_len);
                cJSON *cmd = cJSON_Parse(rx);
                if (cmd) {
                    // Nếu Server gửi kèm mã 'run' mới -> Cập nhật mã run và reset seq về 1
                    cJSON *j_run = cJSON_GetObjectItem(cmd, "run");
                    if (cJSON_IsString(j_run) && strlen(j_run->valuestring) > 0) {
                        strncpy(s_run_id, j_run->valuestring, sizeof(s_run_id) - 1);
                        s_run_id[sizeof(s_run_id) - 1] = '\0';
                        s_seq_num = 1;
                        ESP_LOGI(TAG, "Cap nhat luot chay moi: run = %s, reset seq = 1", s_run_id);
                    }

                    // Đọc mã thứ tự lệnh (seq) và trạng thái đèn mong muốn (v: 1 hoặc 0)
                    cJSON *j_seq = cJSON_GetObjectItem(cmd, "seq");
                    cJSON *j_val = cJSON_GetObjectItem(cmd, "v");
                    uint32_t cmd_seq = cJSON_IsNumber(j_seq) ? (uint32_t)j_seq->valuedouble : 0;
                    int led_state    = cJSON_IsNumber(j_val) ? (int)j_val->valuedouble : 0;

                    // [CHÈN HÀM ĐIỀU KHIỂN GPIO/LED PHẦN CỨNG TẠI ĐÂY: ví dụ set_led(led_state)]
                    ESP_LOGI(TAG, "Thuc thi lenh LED = %d (tuong ung seq = %lu)", led_state, cmd_seq);

                    // Gửi phản hồi lên TOPIC_CMD_ACK ("ee4266/g07/esp32-1/cmd/led/ack")
                    // Lưu ý: Phải giữ nguyên 'cmd_seq' của gói lệnh để Server tính đúng RTT
                    char *ack_msg = build_uniform_payload(cmd_seq, get_now_ms(), VAL_INT, 0, led_state, NULL);
                    if (ack_msg) {
                        esp_mqtt_client_publish(s_mqtt_client, TOPIC_CMD_ACK, ack_msg, 0, 1, 0);
                        free(ack_msg);
                    }
                    cJSON_Delete(cmd);
                }
                free(rx);
            }
            break;
        }

        default:
            break;
    }
}

/**
 * @brief Hàm khởi chạy toàn bộ hệ thống (NVS Boot Counter + SNTP + MQTT Client + LWT).
 *        Gọi hàm này trong app_main() sau khi ESP32-C6 đã kết nối Wi-Fi và có địa chỉ IP.
 */
void start_g07_mqtt_system(void) {
    init_boot_counter();
    init_sntp_sync();

    // Soạn sẵn bản tin "Di chúc" (LWT) với nội dung JSON mang trạng thái "offline" (ts = 0)
    // Nếu ESP32 bị rút nguồn đột ngột, Broker sẽ tự phát bản tin này lên TOPIC_STATUS (Retain = 1)
    char *lwt_msg = build_uniform_payload(0, 0, VAL_STRING, 0, 0, "offline");

    esp_mqtt_client_config_t cfg = {
        .broker.address.uri = BROKER_URI,
        .credentials = {
            .client_id = DEVICE_ID,
            .username = "group7",              // Tài khoản đã cấu hình trong pwfile.txt của Mosquitto
            .authentication.password = "1234567",
        },
        .session = {
            .keepalive = 30,                   // Gửi PINGREQ mỗi 30s; quá 45s mất tín hiệu sẽ kích hoạt LWT
            .last_will = {
                .topic = TOPIC_STATUS,
                .msg = lwt_msg,
                .msg_len = lwt_msg ? strlen(lwt_msg) : 0,
                .qos = 1,
                .retain = 1,
            },
        },
    };

    s_mqtt_client = esp_mqtt_client_init(&cfg);
    esp_mqtt_client_register_event(s_mqtt_client, ESP_EVENT_ANY_ID, mqtt_event_handler, NULL);
    esp_mqtt_client_start(s_mqtt_client);

    // Thư viện esp-mqtt đã sao chép nội dung LWT vào bộ đệm nội bộ nên có thể giải phóng lwt_msg
    if (lwt_msg) free(lwt_msg);
}