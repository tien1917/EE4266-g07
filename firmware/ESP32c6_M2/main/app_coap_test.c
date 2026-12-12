#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <sys/time.h>
#include <arpa/inet.h>
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "freertos/semphr.h"
#include "esp_log.h"
#include "esp_timer.h"
#include "cJSON.h"
#include "coap3/coap.h"
#include "app_mqtt_config.h"
#include "app_coap_test.h"

#define GATEWAY_COAP_IP   "10.42.0.1"
#define COAP_PORT         5683
//#define FIFO_CAPACITY     64    // Lưu tối đa 64 gói (~128s ở chu kỳ 2s) trên SRAM

#define FIFO_CAPACITY     256   // Tăng từ 64 lên 256 gói (~256s ở tốc độ 1 mẫu/s)

#define TOKEN_GET_TIME    0x01
#define TOKEN_POST_CON    0x02
#define TOKEN_POST_NON    0x03

static const char *TAG = "COAP_G07";

extern void rgb_led_on(uint8_t r, uint8_t g, uint8_t b);
extern void rgb_led_off(void);

typedef struct {
    uint32_t seq;
//  char json_payload[192];
    char json_payload[640];     // Tăng từ 192 lên 640 bytes để chứa cả gói có padding ở E5
} telemetry_item_t;

static SemaphoreHandle_t s_coap_mutex = NULL;
static coap_context_t *s_ctx = NULL;
static coap_session_t *s_client_session = NULL;
static bool s_led_state = false;

// Hàng đợi vòng FIFO trên RAM cho Mục 3 (CON POST /telemetry)
static telemetry_item_t s_fifo[FIFO_CAPACITY];
static int s_fifo_head = 0;
static int s_fifo_tail = 0;
static int s_fifo_count = 0;
static bool s_waiting_con_ack = false;
static int64_t s_next_retry_ms = 0;

static uint32_t s_coap_ack_cnt  = 0;
static uint32_t s_coap_retx_cnt = 0;
static uint32_t s_coap_drop_cnt = 0;

static volatile bool s_req_sync_time = false;
static volatile bool s_req_enable_led = false;

static coap_session_t *get_gateway_session(void)
{
    if (s_client_session != NULL) {
        return s_client_session;
    }
    coap_address_t dst_addr;
    coap_address_init(&dst_addr);
    dst_addr.addr.sin.sin_family = AF_INET;
    inet_pton(AF_INET, GATEWAY_COAP_IP, &dst_addr.addr.sin.sin_addr);
    dst_addr.addr.sin.sin_port = htons(COAP_PORT);

    s_client_session = coap_new_client_session(s_ctx, NULL, &dst_addr, COAP_PROTO_UDP);
    return s_client_session;
}

// ============================================================================
// HANDLER XỬ LÝ PHẢN HỒI TỪ GATEWAY (CHO /time VÀ MỤC 3)
// ============================================================================
static coap_response_t client_response_handler(coap_session_t *session,
                                               const coap_pdu_t *sent,
                                               const coap_pdu_t *received,
                                               const coap_mid_t mid)
{
    coap_pdu_code_t code = coap_pdu_get_code(received);
    coap_bin_const_t token = coap_pdu_get_token(received);

    size_t len = 0;
    const uint8_t *data = NULL;
    coap_get_data(received, &len, &data);

    // 1. Phản hồi của CON GET /time (nếu dùng CoAP lấy giờ)
    if (token.length == 1 && token.s[0] == TOKEN_GET_TIME) {
        if (code == COAP_RESPONSE_CODE_CONTENT && data != NULL && len > 0) {
            char buf[96] = {0};
            size_t copy_len = (len < sizeof(buf) - 1) ? len : sizeof(buf) - 1;
            memcpy(buf, data, copy_len);

            int64_t ts_val = 0;
            if (buf[0] == '{') {
                cJSON *json = cJSON_Parse(buf);
                if (json) {
                    cJSON *ts_item = cJSON_GetObjectItem(json, "ts");
                    if (cJSON_IsNumber(ts_item)) {
                        ts_val = (int64_t)ts_item->valuedouble;
                    }
                    cJSON_Delete(json);
                }
            } else {
                ts_val = atoll(buf);
            }

            if (ts_val > 1000000000000LL) {
                struct timeval tv = {
                    .tv_sec = (time_t)(ts_val / 1000LL),
                    .tv_usec = (suseconds_t)((ts_val % 1000LL) * 1000LL)
                };
                settimeofday(&tv, NULL);
                ESP_LOGI(TAG, "[GET /time - OK] Dong bo thoi gian (2.05 Content): ts=%lld ms", ts_val);
            } else if (ts_val > 1700000000LL) {
                struct timeval tv = { .tv_sec = (time_t)ts_val, .tv_usec = 0 };
                settimeofday(&tv, NULL);
                ESP_LOGI(TAG, "[GET /time - OK] Dong bo thoi gian (2.05 Content): ts=%lld s", ts_val);
            }
        }
    }

    // 2. Phản hồi ACK của [MỤC 3] CON POST /telemetry
    if (token.length == 1 && token.s[0] == TOKEN_POST_CON) {
        if (code == COAP_RESPONSE_CODE_CREATED || code == COAP_RESPONSE_CODE_CHANGED) {
            s_coap_ack_cnt++;   // <--- [1] THÊM DÒNG NÀY VÀO ĐÂY
            if (s_fifo_count > 0) {
                uint32_t confirmed_seq = s_fifo[s_fifo_head].seq;
                s_fifo_head = (s_fifo_head + 1) % FIFO_CAPACITY;
                s_fifo_count--;
                ESP_LOGI(TAG, "[MUC 3 - ACK %d.%02d] Da xac nhan seq=%lu -> Xoa khoi FIFO (Con lai: %d)",
                         COAP_RESPONSE_CLASS(code), code & 0x1F,
                         (unsigned long)confirmed_seq, s_fifo_count);
            }
            s_waiting_con_ack = false;
            s_next_retry_ms = 0;
        } else {
            s_waiting_con_ack = false;
            s_next_retry_ms = (esp_timer_get_time() / 1000) + 2000;
        }
    }

    return COAP_RESPONSE_OK;
}

// ============================================================================
// HANDLER KHI HẾT LƯỢT TRUYỀN LẠI RFC 7252 (GIỮ GÓI TIN TRONG FIFO KHI CẮT 30S)
// ============================================================================
static void client_nack_handler(coap_session_t *session,
                                const coap_pdu_t *sent,
                                const coap_nack_reason_t reason,
                                const coap_mid_t mid)
{
    coap_bin_const_t token = coap_pdu_get_token(sent);
    if (token.length == 1 && token.s[0] == TOKEN_POST_CON) {
        s_coap_retx_cnt++;   // <--- [2] THÊM DÒNG NÀY VÀO ĐÂY
        uint32_t head_seq = (s_fifo_count > 0) ? s_fifo[s_fifo_head].seq : 0;
        ESP_LOGW(TAG, "[MUC 3 - TIMEOUT/NACK] Het luot truyen lai RFC 7252 (reason=%d). "
                      "Giu nguyen seq=%lu o dau FIFO (Ton dong: %d goi)",
                 reason, (unsigned long)head_seq, s_fifo_count);
        s_waiting_con_ack = false;
        s_next_retry_ms = (esp_timer_get_time() / 1000) + 2000;
    }
}

// ============================================================================
// HANDLER SERVER TRÊN ESP32 CHO [MỤC 4 & MỤC 5] /actuator/led
// ============================================================================
static void hnd_led_get(coap_resource_t *resource, coap_session_t *session,
                        const coap_pdu_t *request, const coap_string_t *query,
                        coap_pdu_t *response)
{
    char *resp_json = g07_build_uniform_payload(0, g07_get_now_ms(), VAL_INT, 0, s_led_state ? 1 : 0, NULL);
    coap_pdu_set_code(response, COAP_RESPONSE_CODE_CONTENT); // 2.05 Content

    uint8_t cf_buf[2];
    size_t cf_len = coap_encode_var_safe(cf_buf, sizeof(cf_buf), COAP_MEDIATYPE_APPLICATION_JSON);
    coap_add_option(response, COAP_OPTION_CONTENT_FORMAT, cf_len, cf_buf);

    if (resp_json) {
        coap_add_data(response, strlen(resp_json), (const uint8_t *)resp_json);
        ESP_LOGI(TAG, "[MUC 5 - GET /actuator/led] Tra 2.05 Content: %s", resp_json);
        free(resp_json);
    }
}

static void hnd_led_put(coap_resource_t *resource, coap_session_t *session,
                        const coap_pdu_t *request, const coap_string_t *query,
                        coap_pdu_t *response)
{
    coap_mid_t req_mid = coap_pdu_get_mid(request); // <--- Lấy Message ID của gói CoAP nhận được
    size_t len = 0;
    const uint8_t *data = NULL;
    coap_get_data(request, &len, &data);

    char payload[192] = {0};
    if (data != NULL && len > 0) {
        size_t copy_len = (len < sizeof(payload) - 1) ? len : sizeof(payload) - 1;
        memcpy(payload, data, copy_len);
    }

    uint32_t cmd_seq = 0;
    int target_val = -1;

    cJSON *cmd = cJSON_Parse(payload);
    if (cmd) {
        cJSON *j_run = cJSON_GetObjectItem(cmd, "run");
        if (cJSON_IsString(j_run)) {
            g07_set_run_id(j_run->valuestring);
        }
        cJSON *j_seq = cJSON_GetObjectItem(cmd, "seq");
        if (cJSON_IsNumber(j_seq)) {
            cmd_seq = (uint32_t)j_seq->valuedouble;
        }
        cJSON *j_val = cJSON_GetObjectItem(cmd, "v");
        if (cJSON_IsNumber(j_val)) {
            target_val = (int)j_val->valuedouble;
        }
        cJSON_Delete(cmd);
    } else {
        if (strstr(payload, "1") != NULL || strstr(payload, "ON") != NULL || strstr(payload, "on") != NULL) {
            target_val = 1;
        } else if (strstr(payload, "0") != NULL || strstr(payload, "OFF") != NULL || strstr(payload, "off") != NULL) {
            target_val = 0;
        }
    }

    if (target_val == 1) {
        s_led_state = true;
        rgb_led_on(0, 60, 0);
    } else if (target_val == 0) {
        s_led_state = false;
        rgb_led_off();
    }

    char *ack_json = g07_build_uniform_payload(cmd_seq, g07_get_now_ms(), VAL_INT, 0, s_led_state ? 1 : 0, NULL);
    coap_pdu_set_code(response, COAP_RESPONSE_CODE_CHANGED); // 2.04 Changed

    uint8_t cf_buf[2];
    size_t cf_len = coap_encode_var_safe(cf_buf, sizeof(cf_buf), COAP_MEDIATYPE_APPLICATION_JSON);
    coap_add_option(response, COAP_OPTION_CONTENT_FORMAT, cf_len, cf_buf);

    if (ack_json) {
        coap_add_data(response, strlen(ack_json), (const uint8_t *)ack_json);
        ESP_LOGI(TAG, "[MUC 4 - PUT /actuator/led] MID=%u | seq=%lu | Tra 2.04 Changed: %s",req_mid, (unsigned long)cmd_seq, ack_json);
        //    ESP_LOGI(TAG, "[MUC 4 - PUT /actuator/led] Tra 2.04 Changed: %s", ack_json);
        free(ack_json);
    }
}

// ============================================================================
// CÁC HÀM GỬI GÓI TIN NỘI BỘ TRONG COAP TASK
// ============================================================================
static void internal_send_get_time(void)
{
    coap_session_t *session = get_gateway_session();
    if (!session) return;

    coap_pdu_t *pdu = coap_new_pdu(COAP_MESSAGE_CON, COAP_REQUEST_CODE_GET, session);
    if (!pdu) return;

    uint8_t tok = TOKEN_GET_TIME;
    coap_add_token(pdu, 1, &tok);
    coap_add_option(pdu, COAP_OPTION_URI_PATH, 4, (const uint8_t *)"time");

    coap_mid_t mid = coap_send(session, pdu);
    ESP_LOGI(TAG, "[GET /time] Da gui CON GET coap://%s/time (MID=%u)", GATEWAY_COAP_IP, mid);
}

static void internal_send_post_telemetry(coap_pdu_type_t msg_type, uint8_t token_byte,
                                         uint32_t seq, const char *json_str)
{
    coap_session_t *session = get_gateway_session();
    if (!session) return;

    coap_pdu_t *pdu = coap_new_pdu(msg_type, COAP_REQUEST_CODE_POST, session);
    if (!pdu) return;

    coap_add_token(pdu, 1, &token_byte);
    coap_add_option(pdu, COAP_OPTION_URI_PATH, 9, (const uint8_t *)"telemetry");

    uint8_t cf_buf[2];
    size_t cf_len = coap_encode_var_safe(cf_buf, sizeof(cf_buf), COAP_MEDIATYPE_APPLICATION_JSON);
    coap_add_option(pdu, COAP_OPTION_CONTENT_FORMAT, cf_len, cf_buf);

    coap_add_data(pdu, strlen(json_str), (const uint8_t *)json_str);

    coap_mid_t mid = coap_send(session, pdu);
    ESP_LOGI(TAG, "[%s POST /telemetry] MID=%u | payload=%s",
             (msg_type == COAP_MESSAGE_CON) ? "MUC 3 - CON" : "MUC 2 - NON",
             mid, json_str);
}

static void coap_engine_task(void *pvParameters)
{
    coap_startup();
    s_ctx = coap_new_context(NULL);
    coap_register_response_handler(s_ctx, client_response_handler);
    coap_register_nack_handler(s_ctx, client_nack_handler);

    bool led_server_registered = false;

    while (1) {
        xSemaphoreTake(s_coap_mutex, portMAX_DELAY);

        if (s_req_enable_led && !led_server_registered) {
            coap_address_t listen_addr;
            coap_address_init(&listen_addr);
            listen_addr.addr.sin.sin_family = AF_INET;
            listen_addr.addr.sin.sin_addr.s_addr = INADDR_ANY;
            listen_addr.addr.sin.sin_port = htons(COAP_PORT);

            coap_endpoint_t *ep = coap_new_endpoint(s_ctx, &listen_addr, COAP_PROTO_UDP);
            if (ep) {
                coap_resource_t *r_led = coap_resource_init(coap_make_str_const("actuator/led"), 0);
                coap_register_handler(r_led, COAP_REQUEST_GET, hnd_led_get);
                coap_register_handler(r_led, COAP_REQUEST_PUT, hnd_led_put);
                coap_register_handler(r_led, COAP_REQUEST_POST, hnd_led_put);
                coap_add_resource(s_ctx, r_led);
                led_server_registered = true;
                ESP_LOGI(TAG, "[MUC 4 & 5] Da mo CoAP Server /actuator/led tren cong UDP %d", COAP_PORT);
            }
        }

        if (s_req_sync_time) {
            s_req_sync_time = false;
            internal_send_get_time();
        }

        int64_t now_ms = esp_timer_get_time() / 1000;
        if (!s_waiting_con_ack && s_fifo_count > 0 && now_ms >= s_next_retry_ms) {
            telemetry_item_t *head_item = &s_fifo[s_fifo_head];
            internal_send_post_telemetry(COAP_MESSAGE_CON, TOKEN_POST_CON,
                                         head_item->seq, head_item->json_payload);
            s_waiting_con_ack = true;
        }

        coap_io_process(s_ctx, 50);

        xSemaphoreGive(s_coap_mutex);
        vTaskDelay(pdMS_TO_TICKS(10));
    }
}

// ============================================================================
// CÁC HÀM API PUBLIC GỌI TỪ main.c
// ============================================================================
void coap_test_init(void)
{
    g07_init_boot_counter();
    s_coap_mutex = xSemaphoreCreateMutex();
    xTaskCreate(coap_engine_task, "coap_engine", 6144, NULL, 5, NULL);
    vTaskDelay(pdMS_TO_TICKS(100));
}

void coap_test_sync_time(void)
{
    s_req_sync_time = true;
}

void coap_test_enable_led_server(void)
{
    s_req_enable_led = true;
}

void coap_test_send_telemetry_non(double temp_value)
{
    xSemaphoreTake(s_coap_mutex, portMAX_DELAY);
    uint32_t current_seq = g07_next_seq();
    char *json_str = g07_build_uniform_payload(current_seq, g07_get_now_ms(), VAL_DOUBLE, temp_value, 0, NULL);
    if (json_str) {
        internal_send_post_telemetry(COAP_MESSAGE_NON, TOKEN_POST_NON, current_seq, json_str);
        free(json_str);
    }
    xSemaphoreGive(s_coap_mutex);
}

void coap_test_send_telemetry_con(double temp_value)
{
    xSemaphoreTake(s_coap_mutex, portMAX_DELAY);
    uint32_t current_seq = g07_next_seq();
   
    if (s_fifo_count >= FIFO_CAPACITY) {
         s_coap_drop_cnt++;   // <--- [3] THÊM DÒNG NÀY VÀO ĐÂY
        ESP_LOGE(TAG, "[MUC 3 - FIFO FULL] Day hang doi %d goi, bo qua seq=%lu",
                 FIFO_CAPACITY, (unsigned long)s_fifo[s_fifo_head].seq);
        s_fifo_head = (s_fifo_head + 1) % FIFO_CAPACITY;
        s_fifo_count--;
    }

    telemetry_item_t *slot = &s_fifo[s_fifo_tail];
    slot->seq = current_seq;

    char *json_str = g07_build_uniform_payload(current_seq, g07_get_now_ms(), VAL_DOUBLE, temp_value, 0, NULL);
    if (json_str) {
        strncpy(slot->json_payload, json_str, sizeof(slot->json_payload) - 1);
        slot->json_payload[sizeof(slot->json_payload) - 1] = '\0';
        free(json_str);
    }

    s_fifo_tail = (s_fifo_tail + 1) % FIFO_CAPACITY;
    s_fifo_count++;

    ESP_LOGI(TAG, "[MUC 3 - ENQUEUE] Dua seq=%lu vao FIFO (Dang cho gui: %d/%d)",
             (unsigned long)current_seq, s_fifo_count, FIFO_CAPACITY);
    xSemaphoreGive(s_coap_mutex);
}

bool coap_test_is_drained(void)
{
    if (!s_coap_mutex) return true;
    bool drained = true;
    if (xSemaphoreTake(s_coap_mutex, pdMS_TO_TICKS(50)) == pdTRUE) {
        drained = (s_fifo_count == 0 && !s_waiting_con_ack);
        xSemaphoreGive(s_coap_mutex);
    }
    return drained;
}

void coap_test_clear_fifo(void)
{
    if (!s_coap_mutex) return;
    if (xSemaphoreTake(s_coap_mutex, pdMS_TO_TICKS(100)) == pdTRUE) {
        s_fifo_head = 0;
        s_fifo_tail = 0;
        s_fifo_count = 0;
        s_waiting_con_ack = false;
        s_next_retry_ms = 0;
        xSemaphoreGive(s_coap_mutex);
    }
}

void coap_test_reset_counters(void)
{
    s_coap_ack_cnt = 0;
    s_coap_retx_cnt = 0;
    s_coap_drop_cnt = 0;
}

void coap_test_get_counters(uint32_t *ack_cnt, uint32_t *retx_cnt, uint32_t *drop_cnt)
{
    if (ack_cnt) *ack_cnt = s_coap_ack_cnt;
    if (retx_cnt) *retx_cnt = s_coap_retx_cnt;
    if (drop_cnt) *drop_cnt = s_coap_drop_cnt;
}