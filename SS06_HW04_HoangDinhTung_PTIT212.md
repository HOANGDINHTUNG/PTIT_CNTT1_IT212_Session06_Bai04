# MÔN HỌC: AI APPLICATION IN ACTION

# BÀI TẬP VỀ NHÀ SESSION 06 - HW 04

# HỌC VIÊN: HOÀNG ĐÌNH TÙNG - PTIT212

---

# BÀI 4: Thực hành Tích hợp API Vận chuyển Bất đồng bộ (Technical Learning Prompts)

## 1. Yêu cầu & Ý đồ thiết kế

Mục tiêu là hiểu rõ công nghệ thông qua các mức độ nhận thức (Beginner -> Advanced), không chỉ là copy paste code webFlux mà hiểu tại sao Event Loop của Non-blocking giải quyết bế tắc.

## 2. Nội dung Prompt học kỹ thuật

```text
[Vai trò]: Bạn là một Technical Mentor/Architecht giỏi kỹ năng sư phạm truyền đạt.
[Nhiệm vụ]: Tôi đang cố gắng thay thế RestTemplate cũ kỹ sang WebClient (Spring WebFlux) nhưng chưa hiểu rõ thực lực. Hãy cung cấp:
1. Giải thích (Level-based):
- Cấp 1 (Beginner): Hình tượng hóa mô hình xử lý Non-blocking bất đồng bộ bằng hình ảnh một "Nhà hàng Pizza".
- Cấp 2 (Senior): Mô tả kỹ thuật sử dụng hệ thống "Event Loop, Reactive Streams, Mono/Flux".
2. Bảng phân tích (Comparative Analysis): So sánh `RestTemplate` và `WebClient` dưới gánh nặng 10,000 requests/giây ở các khía cạnh: RAM consumption, Thread allocation, và Khả năng chịu đựng Socket.
3. Bài tập (Practical Code): Cấp 1 class `DeliveryIntegrationService` dùng WebClient `POST` để đẩy kiện hàng bên thứ 3. Ràng buộc: Timeout cứng 5 giây, có đoạn `.retry(3)` khi đứt mạng, `@Slf4j` fallback.
```

## 3. Minh chứng chạy thực tế (Log phản hồi của AI)

> **PHẢN HỒI TỪ AI:**
>
> ### Phần 1: Giải thích cơ chế (Level-based)
>
> - **Cấp Beginner (Chủ Quán Pizza):** Bạn vào quán (RestTemplate), bồi bàn túc trực tận bàn đứng chờ bạn nấu xong bếp mới thôi rảnh rang phục vụ bàn khác (tốn nhân lực). Với WebClient, bồi bàn nhận order rồi đưa bếp, sau đó **NGAY LẬP TỨC** chạy sang phục vụ bao nhiêu bàn khác cũng được. Khi nào bill nhà bếp réo chuông (Callback/Sự kiện xong), người bồi bàn mới quành lại xử lý tiếp. Vài người là phục vụ được ngàn khách.
> - **Cấp Senior (Under the hood):** Khác biệt nằm ở Servlet Thread-per-request vs vòng lặp Event Loop. `WebClient` dựa trên Netty vận hành vòng `Event Loop` cực nhanh với vài thread nhỏ. Thay vì chiếm một Thread block lại chờ byte data API truyền về, luồng công việc sẽ trả về 1 Publisher dạng `Mono` (hứa mang lại 1 record) hoặc `Flux` (hứa nhả nhiều logs qua Reactive Streams).
>
> ### Phần 2: Bảng phân tích so sánh chịu tải (10K requests)
>
> | Khía cạnh               | RestTemplate (Blocking)                          | WebClient (Non-Blocking)                      |
> | :---------------------- | :----------------------------------------------- | :-------------------------------------------- |
> | **Mô hình Thread**      | 1 Request = Dành hẳn 1 Thread                    | 1 Thread ảo phục vụ nghìn lượt I/O            |
> | **Khủng hoảng 10k Req** | Cần 10,000 Threads xếp hàng bóp nghẹt tài nguyên | Khỏe re do chỉ ghim nhẹ callback ở Event Loop |
> | **Tài nguyên RAM**      | Dễ tràn (Mỗi thread xơi 1MB RAM ngầm định)       | Ít hao (Rất thân thiện với memory constraint) |
>
> ### Phần 3: Mã tích hợp Thực tế
>
> ```java
> import lombok.extern.slf4j.Slf4j;
> import org.springframework.stereotype.Service;
> import org.springframework.web.reactive.function.client.WebClient;
> import reactor.core.publisher.Mono;
>
> import java.time.Duration;
>
> @Slf4j
> @Service
> public class DeliveryIntegrationService {
>
>     private final WebClient webClient;
>
>     public DeliveryIntegrationService(WebClient.Builder builder) {
>         this.webClient = builder.baseUrl("https://api.viettelpost.com.vn/api/v1/orders").build();
>     }
>
>     public Mono<String> syncOrderToPartner(Order orderDetail) {
>         return webClient.post()
>                 .bodyValue(orderDetail)
>                 .retrieve() // bắt đầu xả stream bắn đi
>                 .bodyToMono(String.class) // Hứa hẹn chờ báo cáo thành công
>                 .timeout(Duration.ofSeconds(5)) // [Quy tắc Time-out 5 giây]
>                 .retry(3) // [Retry tự động cứu lấy sự sống]
>                 .doOnSuccess(res -> log.info("[DELIVERY] Tạo mã vận đơn partner thành công: {}", res))
>                 .doOnError(err -> log.error("[FATAL] Retry thủng lưới, sập API Vận Chuyển: {}", err.getMessage()));
>     }
> }
> ```
