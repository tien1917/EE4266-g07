import asyncio
import time
import aiocoap
import aiocoap.resource as resource

class TimeResource(resource.Resource):
    # Phản hồi cho [GET /time] từ ESP32
    async def render_get(self, request):
        now_ms = int(time.time() * 1000)
        payload = f'{{"ts":{now_ms}}}'.encode('utf-8')
        print(f"[GET /time] Nhan tu ESP32 -> Tra 2.05 Content: {payload.decode()}")
        return aiocoap.Message(code=aiocoap.CONTENT, payload=payload)

class TelemetryResource(resource.Resource):
    # Phản hồi cho [POST /telemetry] (cả NON và CON) từ ESP32
    async def render_post(self, request):
        data = request.payload.decode('utf-8', errors='ignore')
        print(f"[POST /telemetry] ({request.mtype.name}) Nhan: {data}")
        # Trả về 2.04 Changed (nếu là CON, aiocoap tự đóng gói thành ACK 2.04)
        return aiocoap.Message(code=aiocoap.CHANGED, payload=b"OK")

async def main():
    root = resource.Site()
    root.add_resource(['time'], TimeResource())
    root.add_resource(['telemetry'], TelemetryResource())

    # Lắng nghe trên IP Hotspot 10.42.0.1 cổng UDP 5683
    await aiocoap.Context.create_server_context(root, bind=('10.42.0.1', 5683))
    print("=== CoAP Test Server dang chay tai coap://10.42.0.1:5683 ===")
    await asyncio.get_running_loop().create_future()

if __name__ == "__main__":
    asyncio.run(main())