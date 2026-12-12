#include <stdio.h>
#include <string.h>
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"
#include "freertos/event_groups.h"
#include "esp_wifi.h"
#include "esp_event.h"
#include "esp_netif.h"
#include "esp_log.h"
#include "nvs_flash.h"
#include "led_strip.h"
#include "app_mqtt_config.h"
#include "app_coap_test.h"
#include "trial_runner.h"

#define ENABLE_AUTO_TRIAL_RUNNER  1   // 1 = Tự động E1..E6 với run_trial.py | 0 = Test thủ công cũ
#define RGB_LED_GPIO      8
#define WIFI_HOTSPOT_SSID "EE4266-g07"
#define WIFI_HOTSPOT_PASS "12345678"

#define WIFI_CONNECTED_BIT BIT0
static const char *TAG_MAIN = "MAIN_G07";
static EventGroupHandle_t s_wifi_event_group;
static led_strip_handle_t led_strip;

static void wifi_event_handler(void *arg, esp_event_base_t event_base,
                               int32_t event_id, void *event_data)
{
    if (event_base == WIFI_EVENT && event_id == WIFI_EVENT_STA_START) {
        esp_wifi_connect();
    } else if (event_base == WIFI_EVENT && event_id == WIFI_EVENT_STA_DISCONNECTED) {
        xEventGroupClearBits(s_wifi_event_group, WIFI_CONNECTED_BIT);
        esp_wifi_connect();
        ESP_LOGW(TAG_MAIN, "Mat ket noi Wi-Fi Hotspot, dang ket noi lai...");
    } else if (event_base == IP_EVENT && event_id == IP_EVENT_STA_GOT_IP) {
        ip_event_got_ip_t *event = (ip_event_got_ip_t *)event_data;
        ESP_LOGI(TAG_MAIN, "Da nhan IP Hotspot: " IPSTR, IP2STR(&event->ip_info.ip));
        xEventGroupSetBits(s_wifi_event_group, WIFI_CONNECTED_BIT);
    }
}

static void wifi_sta_init(void)
{
    s_wifi_event_group = xEventGroupCreate();

    ESP_ERROR_CHECK(esp_netif_init());
    ESP_ERROR_CHECK(esp_event_loop_create_default());
    esp_netif_create_default_wifi_sta();

    wifi_init_config_t cfg = WIFI_INIT_CONFIG_DEFAULT();
    ESP_ERROR_CHECK(esp_wifi_init(&cfg));

    ESP_ERROR_CHECK(esp_event_handler_instance_register(WIFI_EVENT, ESP_EVENT_ANY_ID,
                                                        &wifi_event_handler, NULL, NULL));
    ESP_ERROR_CHECK(esp_event_handler_instance_register(IP_EVENT, IP_EVENT_STA_GOT_IP,
                                                        &wifi_event_handler, NULL, NULL));

    wifi_config_t wifi_config = {
        .sta = {
            .ssid = WIFI_HOTSPOT_SSID,
            .password = WIFI_HOTSPOT_PASS,
            .threshold.authmode = WIFI_AUTH_WPA2_PSK,
        },
    };

    ESP_ERROR_CHECK(esp_wifi_set_mode(WIFI_MODE_STA));
    ESP_ERROR_CHECK(esp_wifi_set_config(WIFI_IF_STA, &wifi_config));
    ESP_ERROR_CHECK(esp_wifi_start());

    xEventGroupWaitBits(s_wifi_event_group, WIFI_CONNECTED_BIT,
                        pdFALSE, pdTRUE, portMAX_DELAY);
}

void rgb_led_init(void)
{
    led_strip_config_t strip_config = {
        .strip_gpio_num = RGB_LED_GPIO,
        .max_leds = 1,
    };
    led_strip_rmt_config_t rmt_config = {
        .resolution_hz = 10 * 1000 * 1000,
    };
    ESP_ERROR_CHECK(led_strip_new_rmt_device(&strip_config, &rmt_config, &led_strip));
    led_strip_clear(led_strip);
}

void rgb_led_on(uint8_t r, uint8_t g, uint8_t b)
{
    led_strip_set_pixel(led_strip, 0, r, g, b);
    led_strip_refresh(led_strip);
}

void rgb_led_off(void)
{
    led_strip_clear(led_strip);
}

void app_main(void)
{
    esp_err_t ret = nvs_flash_init();
    if (ret == ESP_ERR_NVS_NO_FREE_PAGES || ret == ESP_ERR_NVS_NEW_VERSION_FOUND) {
        ESP_ERROR_CHECK(nvs_flash_erase());
        ret = nvs_flash_init();
    }
    ESP_ERROR_CHECK(ret);

    rgb_led_init();
  
//    rgb_led_on(0, 60, 0);
    wifi_sta_init();
// <--- [VỊ TRÍ 2] CHÈN KHỐI #if ... #else NGAY DƯỚI wifi_sta_init();
//#if ENABLE_AUTO_TRIAL_RUNNER
// =========================================================================
    // CHẾ ĐỘ TỰ ĐỘNG CHO TOÀN BỘ THÍ NGHIỆM E1 .. E6
    // =========================================================================
    start_g07_mqtt_system();        // Bật Luồng B (MQTT) + đếm boot + SNTP
    coap_test_init();               // Bật Luồng A (CoAP)
    coap_test_sync_time();          // Đồng bộ giờ qua CoAP GET /time (Bước 2)
    coap_test_enable_led_server();  // Mở sẵn /actuator/led cho bài điều khiển E6
    trial_runner_start();           // Chờ lệnh từ run_trial.py qua UART0

 //   while (1) {
 //       vTaskDelay(pdMS_TO_TICKS(1000));
//   }
//#else
    // --- TẠM TẮT MQTT ĐỂ CHỈ TEST COAP ---
    // start_g07_mqtt_system();

    // Khởi tạo engine CoAP & bộ đếm boot NVS
 //   coap_test_init();

    // =========================================================================
    // KHU VỰC BẬT/TẮT CÁC MỤC TEST KHỞI TẠO
    // =========================================================================

    // [MỤC 1] Đồng bộ thời gian bằng SNTP từ Gateway 10.42.0.1
    g07_init_sntp_sync();
    // coap_test_sync_time(); // (Bỏ chú thích dòng này nếu muốn dùng CoAP GET /time)

    // [MỤC 4 & MỤC 5] Điều khiển & Kiểm tra LED: Gateway -> ESP32 (/actuator/led)
     coap_test_enable_led_server();

    while (1) {
        // coap_test_sync_time(); // (Bỏ chú thích dòng này nếu muốn dùng CoAP GET /time)
        // --- TẠM TẮT GỬI TELEMETRY QUA MQTT ---
        // send_sensor_telemetry(27.5);

        // =====================================================================
        // KHU VỰC BẬT/TẮT CÁC MỤC TEST GỬI ĐỊNH KỲ (Chỉ bật Mục 2 HOẶC Mục 3)
        // =====================================================================

        //[MỤC 2] Gửi nhanh: ESP32 -> Gateway (NON POST /telemetry, không ACK)
        //coap_test_send_telemetry_non(27.5);

        // [MỤC 3] Gửi tin cậy + Store-and-forward: ESP32 -> Gateway (CON POST /telemetry)
         coap_test_send_telemetry_con(27.5);

        vTaskDelay(pdMS_TO_TICKS(2000));
    }
//#endif
}