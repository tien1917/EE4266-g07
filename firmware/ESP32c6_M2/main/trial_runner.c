#include <stdio.h>
#include <string.h>
#include <stdbool.h>
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "driver/uart.h"
#include "esp_log.h"
#include "esp_timer.h"
#include "esp_system.h"
#include "cJSON.h"
#include "app_mqtt_config.h"
#include "app_coap_test.h"
#include "trial_runner.h"

static const char *TAG = "TRIAL_G07";

#define TRIAL_UART_PORT     UART_NUM_0
#define UART_RX_BUF_SIZE    1024
#define MAX_DRAIN_WAIT_MS   125000  // Giới hạn tối đa 120s cho Bước 6

typedef struct {
    bool active;
    char run_id[64];
    char mode[16];
    int warmup_s;
    int samples;
    int interval_ms;
    int pad_bytes;
} trial_cfg_t;

static volatile bool s_abort_requested = false;
static trial_cfg_t s_pending_trial = {0};
static portMUX_TYPE s_trial_lock = portMUX_INITIALIZER_UNLOCKED;

static bool is_flow_b(const char *mode)
{
    return (strcmp(mode, "B-Q0") == 0 || strcmp(mode, "B-Q1") == 0 || strcmp(mode, "B-Q2") == 0);
}

static void send_one_sample_by_mode(const char *mode, double temp_val, uint32_t *sent_cnt)
{
    if (is_flow_b(mode)) {
        send_sensor_telemetry_ex(temp_val);
        if (sent_cnt) (*sent_cnt)++;
    } else if (strcmp(mode, "A-NON") == 0) {
        coap_test_send_telemetry_non(temp_val);
        if (sent_cnt) (*sent_cnt)++;
    } else if (strcmp(mode, "A-CON") == 0) {
        coap_test_send_telemetry_con(temp_val);
        if (sent_cnt) (*sent_cnt)++;
    }
}

static bool is_mode_drained(const char *mode)
{
    if (is_flow_b(mode)) return g07_mqtt_is_drained();
    if (strcmp(mode, "A-CON") == 0) return coap_test_is_drained();
    return true;
}

static void execute_trial(const trial_cfg_t *cfg)
{
    s_abort_requested = false;

    // Bước 1: Dọn hàng đợi nguồn trước lượt mới & cấu hình động
    coap_test_clear_fifo();
    g07_set_payload_padding(cfg->pad_bytes);

    if (strcmp(cfg->mode, "B-Q0") == 0)      g07_set_mqtt_qos(0);
    else if (strcmp(cfg->mode, "B-Q1") == 0) g07_set_mqtt_qos(1);
    else if (strcmp(cfg->mode, "B-Q2") == 0) g07_set_mqtt_qos(2);

    TickType_t period_ticks = pdMS_TO_TICKS(cfg->interval_ms > 0 ? cfg->interval_ms : 1000);
    if (period_ticks == 0) period_ticks = 1;

    // Bước 4: Warm-up (run = "<run_id>-warmup", không tính vào kết quả)
    if (cfg->warmup_s > 0 && !s_abort_requested) {
        char warmup_run[80];
        snprintf(warmup_run, sizeof(warmup_run), "%s-warmup", cfg->run_id);
        g07_set_run_id(warmup_run);

        int warmup_samples = (cfg->warmup_s * 1000) / (cfg->interval_ms > 0 ? cfg->interval_ms : 1000);
        TickType_t last_wake = xTaskGetTickCount();
        for (int i = 0; i < warmup_samples && !s_abort_requested; i++) {
            send_one_sample_by_mode(cfg->mode, 27.5, NULL);
            vTaskDelayUntil(&last_wake, period_ticks);
        }
        vTaskDelay(pdMS_TO_TICKS(300));
    }

    // Bước 5: Sinh N mẫu chính thức (seq = 1 .. samples)
    uint32_t sent_count = 0;
    g07_reset_mqtt_counters();
    coap_test_reset_counters();

    if (!s_abort_requested) {
        g07_set_run_id(cfg->run_id); // Reset seq = 1
        TickType_t last_wake = xTaskGetTickCount();
        for (int i = 0; i < cfg->samples && !s_abort_requested; i++) {
            double sim_temp = 27.0 + (i % 10) * 0.1;
            send_one_sample_by_mode(cfg->mode, sim_temp, &sent_count);
            vTaskDelayUntil(&last_wake, period_ticks);
        }
    }

    // Bước 6: Ngừng sinh mẫu & Drain outbox/FIFO
    int64_t t_drain_start = esp_timer_get_time() / 1000;
    vTaskDelay(pdMS_TO_TICKS(300));

    while (!s_abort_requested) {
        if (is_mode_drained(cfg->mode)) break;
        if (((esp_timer_get_time() / 1000) - t_drain_start) >= MAX_DRAIN_WAIT_MS) break;
        vTaskDelay(pdMS_TO_TICKS(100));
    }

    // Bước 7: Xuất bộ đếm nguồn & tín hiệu TRIAL_DRAIN_DONE cho run_trial.py
    uint32_t ack_cnt = 0, fail_cnt = 0, retx_cnt = 0, drop_cnt = 0;
    if (is_flow_b(cfg->mode)) {
        g07_get_mqtt_counters(&ack_cnt, &fail_cnt);
    } else if (strcmp(cfg->mode, "A-CON") == 0) {
        coap_test_get_counters(&ack_cnt, &retx_cnt, &drop_cnt);
        fail_cnt = drop_cnt;
    } else {
        ack_cnt = sent_count;
    }

    printf("TRIAL_DRAIN_DONE run=%s mode=%s sent=%lu ack=%lu fail=%lu retx=%lu drop=%lu\n",
           cfg->run_id, cfg->mode,
           (unsigned long)sent_count, (unsigned long)ack_cnt,
           (unsigned long)fail_cnt, (unsigned long)retx_cnt, (unsigned long)drop_cnt);
    fflush(stdout);

    g07_set_payload_padding(0);
    g07_set_run_id("IDLE");
}

static void parse_uart_line(const char *line)
{
    if (!line || line[0] != '{') return;
    cJSON *root = cJSON_Parse(line);
    if (!root) return;

    cJSON *j_cmd = cJSON_GetObjectItem(root, "cmd");
    if (cJSON_IsString(j_cmd)) {
        if (strcmp(j_cmd->valuestring, "START_TRIAL") == 0) {
            cJSON *j_run  = cJSON_GetObjectItem(root, "run");
            cJSON *j_mode = cJSON_GetObjectItem(root, "mode");
            cJSON *j_warm = cJSON_GetObjectItem(root, "warmup_s");
            cJSON *j_samp = cJSON_GetObjectItem(root, "samples");
            cJSON *j_intv = cJSON_GetObjectItem(root, "interval_ms");
            cJSON *j_pad  = cJSON_GetObjectItem(root, "pad_bytes");

            if (cJSON_IsString(j_run) && cJSON_IsString(j_mode)) {
                taskENTER_CRITICAL(&s_trial_lock);
                strncpy(s_pending_trial.run_id, j_run->valuestring, sizeof(s_pending_trial.run_id) - 1);
                s_pending_trial.run_id[sizeof(s_pending_trial.run_id) - 1] = '\0';
                strncpy(s_pending_trial.mode, j_mode->valuestring, sizeof(s_pending_trial.mode) - 1);
                s_pending_trial.mode[sizeof(s_pending_trial.mode) - 1] = '\0';
                s_pending_trial.warmup_s    = cJSON_IsNumber(j_warm) ? j_warm->valueint : 10;
                s_pending_trial.samples     = cJSON_IsNumber(j_samp) ? j_samp->valueint : 200;
                s_pending_trial.interval_ms = cJSON_IsNumber(j_intv) ? j_intv->valueint : 1000;
                s_pending_trial.pad_bytes   = cJSON_IsNumber(j_pad)  ? j_pad->valueint  : 0;
                s_pending_trial.active      = true;
                taskEXIT_CRITICAL(&s_trial_lock);
            }
        } else if (strcmp(j_cmd->valuestring, "STOP_TRIAL") == 0) {
            s_abort_requested = true;
        } else if (strcmp(j_cmd->valuestring, "SYNC_TIME") == 0) {
            coap_test_sync_time();
            printf("CLOCK_SYNC_TRIGGERED local_ms=%lld\n", (long long)g07_get_now_ms());
            fflush(stdout);
        } else if (strcmp(j_cmd->valuestring, "CLEAR_QUEUES") == 0) {
            coap_test_clear_fifo();
            g07_reset_mqtt_counters();
            coap_test_reset_counters();
            printf("QUEUES_CLEARED\n");
            fflush(stdout);
        } else if (strcmp(j_cmd->valuestring, "REBOOT") == 0) {
            printf("REBOOTING_NOW\n");
            fflush(stdout);
            vTaskDelay(pdMS_TO_TICKS(100));
            esp_restart();
        }
    }
    cJSON_Delete(root);
}

static void uart_rx_task(void *pvParameters)
{
    if (!uart_is_driver_installed(TRIAL_UART_PORT)) {
        uart_driver_install(TRIAL_UART_PORT, UART_RX_BUF_SIZE, 0, 0, NULL, 0);
    }
    char line_buf[512];
    size_t line_pos = 0;
    uint8_t ch;

    while (1) {
        int len = uart_read_bytes(TRIAL_UART_PORT, &ch, 1, pdMS_TO_TICKS(50));
        if (len > 0) {
            if (ch == '\n' || ch == '\r') {
                if (line_pos > 0) {
                    line_buf[line_pos] = '\0';
                    parse_uart_line(line_buf);
                    line_pos = 0;
                }
            } else if (line_pos < sizeof(line_buf) - 1) {
                line_buf[line_pos++] = (char)ch;
            } else {
                line_pos = 0;
            }
        }
    }
}

static void trial_exec_task(void *pvParameters)
{
    trial_cfg_t current_cfg;
    while (1) {
        bool has_job = false;
        taskENTER_CRITICAL(&s_trial_lock);
        if (s_pending_trial.active) {
            current_cfg = s_pending_trial;
            s_pending_trial.active = false;
            has_job = true;
        }
        taskEXIT_CRITICAL(&s_trial_lock);

        if (has_job) execute_trial(&current_cfg);
        vTaskDelay(pdMS_TO_TICKS(50));
    }
}

void trial_runner_start(void)
{
    xTaskCreate(uart_rx_task, "trial_uart_rx", 4096, NULL, 6, NULL);
    xTaskCreate(trial_exec_task, "trial_exec", 6144, NULL, 5, NULL);
    ESP_LOGI(TAG, "San sang nhan lenh E1..E6 qua UART0.");
}