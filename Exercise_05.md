# BÀI 5: Thực hành Thiết kế Hệ thống Hướng Sự kiện và Xử lý Đơn hàng (Creative/Advanced)

**Họ và tên:** Lu Nhựt Đình
**Mã sinh viên:** N24DTCN022

## 1. Ý đồ thiết kế quy trình 3 bước (Event-Driven System Design)
Hệ thống Hướng Sự Kiện (Event-Driven) là một bài toán rất phức tạp đòi hỏi phải lường trước các thảm họa kỹ thuật (Disaster Recovery).
- **Bước 1 (Options & Trade-offs):** Khảo sát 2 nền tảng Message Broker thống trị thị trường (Kafka vs RabbitMQ). Việc chọn đúng công cụ sẽ định hình toàn bộ khả năng mở rộng (Scalability) của dự án sau này.
- **Bước 2 (What-if Scenario & Idempotency):** Một lỗi kinh điển của Event-Driven là "Bắn sự kiện trùng lặp" (Duplicate Events). Rất có thể Consumer đã xử lý xong nhưng không kịp báo Cờ xác nhận (ACK) do mạng chập chờn, khiến Broker phân phối lại tin nhắn đó. Tôi bắt AI phân tích giả định này và đưa ra phương án dùng Redis khóa ID sự kiện (Idempotency Key) để tránh gửi lặp email (spam).
- **Bước 3 (Code Generation with CoT):** Bắt AI áp dụng kiến trúc đã thống nhất để code một Kafka Consumer thực tế bằng Spring Boot, đi kèm logic bẫy lỗi và Dead Letter Queue (DLQ). Kỹ thuật CoT ép AI không được quên nghiệp vụ Redis Idempotency đã chốt ở Bước 2.

---

## 2. Minh chứng thực tế (Log Chat 3 Lượt Iterative Prompting)

### Lượt Chat 1: So sánh Kafka vs RabbitMQ

**Người dùng (Prompt Bước 1):**
```text
Hãy đóng vai là Kiến trúc sư hệ thống (System Designer). Để phát triển hệ thống Hướng sự kiện (Event-Driven) cho luồng hoàn tất đơn hàng, tôi cần một Message Broker để phân phối sự kiện `OrderCompletedEvent`.
Hãy đề xuất và so sánh 2 giải pháp: Apache Kafka và RabbitMQ. Hãy lập bảng so sánh chi tiết dựa trên: Hiệu năng xử lý (Throughput), Khả năng mở rộng (Scalability), và Độ tin cậy (Cơ chế lưu trữ tin nhắn).
```

**AI phản hồi:**
```text
Chào bạn, việc lựa chọn giữa Kafka và RabbitMQ phụ thuộc rất lớn vào định hướng quy mô dự án. Dưới đây là bảng phân tích so sánh:

| Tiêu chí | RabbitMQ (Smart Broker, Dumb Consumer) | Apache Kafka (Dumb Broker, Smart Consumer) |
| :--- | :--- | :--- |
| **Hiệu năng (Throughput)** | Trung bình - Cao (~100k messages/giây) | Cực đỉnh (Hàng triệu messages/giây) |
| **Khả năng mở rộng (Scalability)**| Giới hạn ở mức Cluster cục bộ | Thiết kế sinh ra để Scale-out (Mở rộng theo chiều ngang) qua các Partitions cực tốt. |
| **Cơ chế lưu trữ (Độ tin cậy)** | Lưu trên RAM/Disk. Xóa ngay tin nhắn sau khi Consumer xác nhận (ACK). Dùng xong là vứt bỏ. | Lưu trên ổ cứng thành các Log nối tiếp (Append-only log). Tin nhắn vẫn TỒN TẠI sau khi đọc (đến khi hết hạn). |

**Khuyến nghị:** Đối với luồng Order Event của TMĐT, vì sự kiện này có thể được nhiều dịch vụ khác (Email, Kho, Khách hàng) đọc lại từ quá khứ (Replay data), **Apache Kafka** là sự lựa chọn kiến trúc tối ưu và đáng tin cậy nhất.
```

---

### Lượt Chat 2: Kịch bản sập hệ thống (What-if Scenario) và Idempotency

**Người dùng (Prompt Bước 2):**
```text
Chốt phương án dùng Kafka. Nhưng giả sử: "Nếu dịch vụ Email Service bị sập nguồn liên tục trong 3 tiếng, các sự kiện Kafka bắn tới có bị mất trắng không?".
Và khi Email Service sống lại, làm thế nào để đảm bảo nó chỉ tiêu thụ và gửi đúng 1 email cho mỗi sự kiện (chống gửi trùng email - Idempotency)? 
Hãy đề xuất giải pháp kỹ thuật sử dụng Redis làm Idempotency Key Store.
```

**AI phản hồi:**
```text
**1. Rủi ro sập nguồn trong 3 tiếng:**
Không bị mất! Khác với RabbitMQ, Kafka lưu trữ tin nhắn bền vững trên ổ cứng (Persistent Disk) theo thời gian cấu hình (ví dụ 7 ngày). Do đó, Email Service chết 3 tiếng, Kafka vẫn giữ an toàn các sự kiện. Khi Email Service sống lại, nó sẽ tiếp tục đọc (poll) dữ liệu từ điểm dừng cuối cùng (offset) và xử lý dồn.

**2. Bài toán chống gửi trùng (Idempotency) bằng Redis:**
Trong Kafka, khái niệm "At-least-once delivery" (Chuyển phát ít nhất 1 lần) là phổ biến, dẫn đến rủi ro 1 tin nhắn có thể bị gửi 2 lần (do lỗi mạng lúc gửi ACK). Để tránh việc spam email khách hàng, ta dùng Redis làm chốt chặn:
- Bước 1: Khi nhận Event, lấy `eventId` (phải là UUID duy nhất).
- Bước 2: Gọi Redis lệnh `SETNX` (Set if Not eXists) với key là `processed_event:{eventId}`. 
- Bước 3: Nếu Redis trả về 1 (Thành công): Nghĩa là Event này chưa từng xử lý -> Gửi Email và set Expiry cho Key (vd: 7 ngày).
- Bước 4: Nếu Redis trả về 0 (Thất bại): Event này ĐÃ xử lý trong quá khứ -> Bỏ qua (Skip), không gửi mail nữa.
```

---

### Lượt Chat 3: Sinh mã Kafka Consumer theo CoT (Redis + DLQ)

**Người dùng (Prompt Bước 3):**
```text
Tuyệt vời. Giờ hãy đóng vai Senior Developer. Áp dụng cấu trúc tư duy CoT (suy nghĩ từng bước ra màn hình) để viết mã nguồn Java Spring Boot cho Class `OrderEventListener` (là Kafka Consumer).
Ràng buộc: Dùng `@KafkaListener`. Bắt buộc tích hợp `StringRedisTemplate` để kiểm tra Idempotency như đã chốt ở Bước 2. Nếu việc gọi logic gửi Email thất bại (ném exception), dùng annotation `@RetryableTopic` để cấu hình tự động Retry 3 lần, nếu vẫn hỏng thì đẩy vào Dead Letter Queue (DLQ). Thêm log đầy đủ bằng `@Slf4j`.
```

**AI phản hồi:**
```text
Dưới đây là luồng suy luận của tôi (Chain-of-thought) để thực thi nhiệm vụ phức tạp này:
1. Nhận bản tin Kafka dưới dạng String JSON qua annotation `@KafkaListener`.
2. Trích xuất `eventId` để làm Key cho Redis (Ví dụ: `idempotent:email:event123`).
3. Sử dụng Redis `setIfAbsent()` (Tương đương SETNX) với thời gian sống TTL = 24h. Nếu trả về False -> Log cảnh báo lặp và DỪNG LẠI.
4. Nếu trả về True -> Kích hoạt logic gửi Email.
5. Để quản lý lỗi, áp dụng Spring Kafka `@RetryableTopic(attempts = "3")`. Framework sẽ tự động tạo Topic Retry và Topic DLT (Dead Letter Topic) ngầm định.

**Mã nguồn Java hoàn chỉnh:**
```java
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.DltStrategy;
import org.springframework.stereotype.Service;

import java.time.Duration;

@Slf4j
@Service
public class OrderEventListener {

    private final StringRedisTemplate redisTemplate;
    private final EmailService emailService;

    public OrderEventListener(StringRedisTemplate redisTemplate, EmailService emailService) {
        this.redisTemplate = redisTemplate;
        this.emailService = emailService;
    }

    /**
     * @RetryableTopic cấu hình: 
     * - Thử lại tối đa 3 lần nếu có lỗi.
     * - Nếu sau 3 lần vẫn lỗi -> Đẩy vào Dead Letter Queue (Topic có hậu tố -dlt)
     */
    @RetryableTopic(
            attempts = "3",
            dltStrategy = DltStrategy.FAIL_ON_ERROR
    )
    @KafkaListener(topics = "order-completed-topic", groupId = "email-notification-group")
    public void consumeOrderEvent(String eventJson) {
        log.info("Nhận được sự kiện OrderCompleted từ Kafka: {}", eventJson);

        // Giả lập trích xuất EventID và Dữ liệu từ JSON (Trong thực tế dùng ObjectMapper)
        String eventId = extractEventIdFromJson(eventJson); 
        String customerEmail = extractEmailFromJson(eventJson);

        // 1. Kiểm tra Idempotency bằng Redis SETNX
        String redisKey = "idempotent:email:" + eventId;
        Boolean isFirstTime = redisTemplate.opsForValue()
                .setIfAbsent(redisKey, "PROCESSED", Duration.ofHours(24));

        if (Boolean.FALSE.equals(isFirstTime)) {
            // Lọc Trùng lặp: Tin nhắn bị duplicate từ Kafka
            log.warn("Sự kiện {} đã được xử lý gửi mail trước đó! BOUNCE/Bỏ qua để chống Spam.", eventId);
            return;
        }

        // 2. Logic xử lý chính (Gửi Email)
        try {
            log.info("Bắt đầu gọi Mail Server gửi email cho khách: {}", customerEmail);
            emailService.sendConfirmationEmail(customerEmail, eventJson);
            log.info("Gửi thư thành công cho sự kiện {}", eventId);
        } catch (Exception e) {
            // Xóa key Redis để lần Retry sau của Kafka còn có thể tiếp tục chạy lại
            redisTemplate.delete(redisKey);
            log.error("Lỗi khi gửi email cho sự kiện {}: {}", eventId, e.getMessage());
            
            // Ném exception để trigger cơ chế @RetryableTopic của Kafka
            throw new RuntimeException("Gửi email thất bại, yêu cầu Retry", e);
        }
    }

    /**
     * Phương thức Lắng nghe Dead Letter Queue (DLQ)
     * Các message thử 3 lần không được sẽ chui vào đây để lưu trữ/báo cáo.
     */
    @KafkaListener(topics = "order-completed-topic-dlt", groupId = "email-notification-group")
    public void handleDlt(String failedEventJson) {
        log.error("CRITICAL: Sự kiện đã bị đẩy vào DLQ do lỗi hỏng nặng không thể phục hồi: {}", failedEventJson);
        // Có thể cấu hình gửi cảnh báo SMS/Slack cho System Admin tại đây
    }

    // Các hàm phụ trợ (Mocks)
    private String extractEventIdFromJson(String json) { return "evt_" + json.hashCode(); }
    private String extractEmailFromJson(String json) { return "customer@example.com"; }
}
```
```
