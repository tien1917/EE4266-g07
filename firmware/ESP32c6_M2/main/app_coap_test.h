#ifndef APP_COAP_TEST_H
#define APP_COAP_TEST_H
#include <stdbool.h>
#ifdef __cplusplus
extern "C" {
#endif

// Khởi tạo engine CoAP (libcoap) và bộ đếm boot NVS
void coap_test_init(void);

// [TÙY CHỌN MỤC 1] ESP32 -> Gateway: CON GET /time (nếu không dùng SNTP)
void coap_test_sync_time(void);

// [MỤC 2] ESP32 -> Gateway: NON POST /telemetry (Gửi không cần ACK)
void coap_test_send_telemetry_non(double temp_value);

// [MỤC 3] ESP32 -> Gateway: CON POST /telemetry (Hàng đợi FIFO Store-and-forward)
void coap_test_send_telemetry_con(double temp_value);

// [MỤC 4 & 5] Gateway -> ESP32: Mở CoAP Server /actuator/led (PUT & GET)
void coap_test_enable_led_server(void);

// Quản lý hàng đợi FIFO & bộ đếm CoAP cho Bước 1, Bước 6 và Bước 7
bool coap_test_is_drained(void);
void coap_test_clear_fifo(void);
void coap_test_reset_counters(void);
void coap_test_get_counters(uint32_t *ack_cnt, uint32_t *retx_cnt, uint32_t *drop_cnt);

#ifdef __cplusplus
}
#endif

#endif // APP_COAP_TEST_H