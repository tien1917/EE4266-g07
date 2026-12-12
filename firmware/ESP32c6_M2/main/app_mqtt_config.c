/**
 * @file    app_mqtt_config.c
 * @brief   Cấu hình MQTT, SNTP & Đóng gói Payload JSON thống nhất (6 trường)
 *          Đề tài: Mạng IoT EE4266 - Nhóm g07 - Thiết bị esp32-1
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
#include "app_mqtt_config.h"

static const char *TAG = "ESP32_G07";

// =========================================================================
// 1. CẤU HÌNH ĐỊNH DANH & BỘ 4 TOPIC CHUẨN (MỤC 5.2 - NHÓM G07)
// =========================================================================
#define GROUP_ID        "g07"
#define DEVICE_ID       "esp32-1"
#define BROKER_URI      "mqtt://192.168.100.2:1883"  // IP Windows Server chạy Mosquitto
#define NTP_SERVER_IP   "10.42.0.1"                  // IP Linux Gateway trên mạng Hotspot

#define TOPIC_SENSOR    "ee4266/" GROUP_ID "/" DEVICE_ID "/sensor/temp"
#define TOPIC_CMD_LED   "ee4266/" GROUP_ID "/" DEVICE_ID "/cmd/led"
#define TOPIC_CMD_ACK   "ee4266/" GROUP_ID "/" DEVICE_ID "/cmd/led/ack"
#define TOPIC_STATUS    "ee4266/" GROUP_ID "/" DEVICE_ID "/status"

// =========================================================================
// 2. BIẾN TRẠNG THÁI TOÀN CỤC CHO PAYLOAD & QOS DÙNG CHUNG
// =========================================================================
static int      s_mqtt_qos    = G07_MQTT_QOS; // Biến QoS dùng chung (0, 1 hoặc 2)
static uint32_t s_boot_count  = 0;
static uint32_t s_seq_num     = 1;
static char     s_run_id[64]  = "IDLE";
static bool     s_boot_inited = false;
static bool     s_sntp_inited = false;
static esp_mqtt_client_handle_t s_mqtt_client = NULL;

static int      s_pad_bytes       = 0;
static uint32_t s_mqtt_ack_cnt    = 0;
static uint32_t s_mqtt_fail_cnt   = 0;

void g07_set_mqtt_qos(int qos) {
    if (qos >= 0 && qos <= 2) {
        s_mqtt_qos = qos;
        ESP_LOGI(TAG, "Da cap nhat muc MQTT QoS = %d", s_mqtt_qos);
    } else {
        ESP_LOGW(TAG, "Gia tri QoS=%d khong hop le (chi nhan 0, 1, 2), giu nguyen QoS=%d", qos, s_mqtt_qos);
    }
}

void g07_init_boot_counter(void) {
    if (s_boot_inited) return;
    s_boot_inited = true;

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
        ESP_LOGI(TAG, "Khoi dong lan thu (boot): %lu", (unsigned long)s_boot_count);
    }
}

void g07_init_sntp_sync(void) {
    if (s_sntp_inited) return;
    s_sntp_inited = true;

    esp_sntp_setoperatingmode(ESP_SNTP_OPMODE_POLL);
    esp_sntp_setservername(0, NTP_SERVER_IP);
    esp_sntp_init();

    int retry = 0;
    while (esp_sntp_get_sync_status() == SNTP_SYNC_STATUS_RESET && ++retry <= 10) {
        ESP_LOGI(TAG, "Dang cho dong bo gio SNTP tu %s (%d/10)...", NTP_SERVER_IP, retry);
        vTaskDelay(pdMS_TO_TICKS(500));
    }
    ESP_LOGI(TAG, "Dong bo SNTP xong! Thoi gian he thong (ms): %lld", g07_get_now_ms());
}

int64_t g07_get_now_ms(void) {
    struct timeval tv;
    gettimeofday(&tv, NULL);
    return (int64_t)tv.tv_sec * 1000LL + (tv.tv_usec / 1000LL);
}

uint32_t g07_next_seq(void) {
    return s_seq_num++;
}

void g07_set_run_id(const char *new_run) {
    if (new_run && strlen(new_run) > 0) {
        strncpy(s_run_id, new_run, sizeof(s_run_id) - 1);
        s_run_id[sizeof(s_run_id) - 1] = '\0';
        s_seq_num = 1;
        ESP_LOGI(TAG, "Cap nhat luot chay moi: run = %s, reset seq = 1", s_run_id);
    }
}

// =========================================================================
// 3. HÀM ĐÓNG GÓI PAYLOAD JSON 6 TRƯỜNG DÙNG CHUNG CHO MỌI TOPIC/RESOURCE
// =========================================================================
char* g07_build_uniform_payload(uint32_t seq, int64_t ts, val_type_t type,
                                double d_val, int i_val, const char *s_val) {
    cJSON *root = cJSON_CreateObject();
    if (!root) return NULL;

    cJSON_AddStringToObject(root, "run",  s_run_id);
    cJSON_AddStringToObject(root, "dev",  DEVICE_ID);
    cJSON_AddNumberToObject(root, "boot", (double)s_boot_count);
    cJSON_AddNumberToObject(root, "seq",  (double)seq);
    cJSON_AddNumberToObject(root, "ts",   (double)ts);

    if (type == VAL_DOUBLE)      cJSON_AddNumberToObject(root, "v", d_val);
    else if (type == VAL_INT)    cJSON_AddNumberToObject(root, "v", (double)i_val);
    else if (type == VAL_STRING) cJSON_AddStringToObject(root, "v", s_val ? s_val : "");

    if (s_pad_bytes > 0) {
        int len = (s_pad_bytes > 400) ? 400 : s_pad_bytes;
        char *pad_buf = malloc(len + 1);
        if (pad_buf) {
            memset(pad_buf, 'X', len);
            pad_buf[len] = '\0';
            cJSON_AddStringToObject(root, "pad", pad_buf);
            free(pad_buf);
        }
    }

    char *json_str = cJSON_PrintUnformatted(root);
    cJSON_Delete(root);
    return json_str;
}

void send_sensor_telemetry(double temp_value) {
    if (!s_mqtt_client) return;

    char *payload = g07_build_uniform_payload(g07_next_seq(), g07_get_now_ms(), VAL_DOUBLE, temp_value, 0, NULL);
    if (payload) {
        // [1] Publish dữ liệu cảm biến theo s_mqtt_qos
        esp_mqtt_client_publish(s_mqtt_client, TOPIC_SENSOR, payload, 0, s_mqtt_qos, 0);
        free(payload);
    }
}

// =========================================================================
// 4. XỬ LÝ SỰ KIỆN MQTT (CHỈ CHẠY KHI GỌI start_g07_mqtt_system())
// =========================================================================
static void mqtt_event_handler(void *arg, esp_event_base_t base, int32_t event_id, void *event_data) {
    esp_mqtt_event_handle_t event = event_data;

    switch ((esp_mqtt_event_id_t)event_id) {
        case MQTT_EVENT_CONNECTED: {
            ESP_LOGI(TAG, "Da ket noi Mosquitto Broker (%s) voi QoS = %d!", BROKER_URI, s_mqtt_qos);

            // [2] Subscribe nhận lệnh LED theo s_mqtt_qos
            esp_mqtt_client_subscribe(s_mqtt_client, TOPIC_CMD_LED, s_mqtt_qos);

            // [3] Publish Birth Message ("online") theo s_mqtt_qos
            char *online_msg = g07_build_uniform_payload(0, g07_get_now_ms(), VAL_STRING, 0, 0, "online");
            if (online_msg) {
                esp_mqtt_client_publish(s_mqtt_client, TOPIC_STATUS, online_msg, 0, s_mqtt_qos, 1);
                free(online_msg);
            }
            break;
        }

        case MQTT_EVENT_DATA: {
            if (strncmp(event->topic, TOPIC_CMD_LED, event->topic_len) == 0) {
                char *rx = strndup(event->data, event->data_len);
                cJSON *cmd = cJSON_Parse(rx);
                if (cmd) {
                    cJSON *j_run = cJSON_GetObjectItem(cmd, "run");
                    if (cJSON_IsString(j_run)) {
                        g07_set_run_id(j_run->valuestring);
                    }

                    cJSON *j_seq = cJSON_GetObjectItem(cmd, "seq");
                    cJSON *j_val = cJSON_GetObjectItem(cmd, "v");
                    uint32_t cmd_seq = cJSON_IsNumber(j_seq) ? (uint32_t)j_seq->valuedouble : 0;
                    int led_state    = cJSON_IsNumber(j_val) ? (int)j_val->valuedouble : 0;

                    ESP_LOGI(TAG, "Thuc thi lenh LED = %d (tuong ung seq = %lu)", led_state, (unsigned long)cmd_seq);

                    // [4] Publish phản hồi ACK lệnh LED theo s_mqtt_qos
                    char *ack_msg = g07_build_uniform_payload(cmd_seq, g07_get_now_ms(), VAL_INT, 0, led_state, NULL);
                    if (ack_msg) {
                        esp_mqtt_client_publish(s_mqtt_client, TOPIC_CMD_ACK, ack_msg, 0, s_mqtt_qos, 0);
                        free(ack_msg);
                    }
                    cJSON_Delete(cmd);
                }
                free(rx);
            }
            break;
        }

        case MQTT_EVENT_PUBLISHED:
            s_mqtt_ack_cnt++;
            break;

        case MQTT_EVENT_ERROR:
            s_mqtt_fail_cnt++;
            break;

        default:
            break;
    }
}

void start_g07_mqtt_system(void) {
    g07_init_boot_counter();
    g07_init_sntp_sync();

    ESP_LOGI(TAG, "Khoi tao he thong MQTT voi muc QoS chung = %d", s_mqtt_qos);
    char *lwt_msg = g07_build_uniform_payload(0, 0, VAL_STRING, 0, 0, "offline");

    esp_mqtt_client_config_t cfg = {
        .broker.address.uri = BROKER_URI,
        .credentials = {
            .client_id = DEVICE_ID,
            .username = "group7",
            .authentication.password = "1234567",
        },
        .session = {
            .keepalive = 30,
            .disable_clean_session = true,   // <--- [THÊM DÒNG NÀY]
            .last_will = {
                .topic = TOPIC_STATUS,
                .msg = lwt_msg,
                .msg_len = lwt_msg ? strlen(lwt_msg) : 0,
                .qos = s_mqtt_qos, // [5] Mức QoS cho bản tin di chúc LWT
                .retain = 1,
            },
        },
    };

    s_mqtt_client = esp_mqtt_client_init(&cfg);
    esp_mqtt_client_register_event(s_mqtt_client, ESP_EVENT_ANY_ID, mqtt_event_handler, NULL);
    esp_mqtt_client_start(s_mqtt_client);

    if (lwt_msg) free(lwt_msg);
}


void g07_set_payload_padding(int pad_bytes) {
    s_pad_bytes = (pad_bytes > 0) ? pad_bytes : 0;
}

void g07_reset_mqtt_counters(void) {
    s_mqtt_ack_cnt = 0;
    s_mqtt_fail_cnt = 0;
}

void g07_get_mqtt_counters(uint32_t *ack_cnt, uint32_t *fail_cnt) {
    if (ack_cnt) *ack_cnt = s_mqtt_ack_cnt;
    if (fail_cnt) *fail_cnt = s_mqtt_fail_cnt;
}

int send_sensor_telemetry_ex(double temp_value) {
    if (!s_mqtt_client) return -1;
    int msg_id = -1;
    char *payload = g07_build_uniform_payload(g07_next_seq(), g07_get_now_ms(), VAL_DOUBLE, temp_value, 0, NULL);
    if (payload) {
        msg_id = esp_mqtt_client_publish(s_mqtt_client, TOPIC_SENSOR, payload, 0, s_mqtt_qos, 0);
        if (msg_id < 0) {
            s_mqtt_fail_cnt++;
        } else if (s_mqtt_qos == 0) {
            s_mqtt_ack_cnt++; // QoS 0 không có gói PUBACK phản hồi từ Broker
        }
        free(payload);
    }
    return msg_id;
}

bool g07_mqtt_is_drained(void) {
    if (!s_mqtt_client) return true;
    return (esp_mqtt_client_get_outbox_size(s_mqtt_client) == 0);
}