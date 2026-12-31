# Báo cáo Thiết kế Hệ thống — Thuật toán Bầu cử Bully Algorithm (INT1405 — Lab 04)

**Học phần:** INT1405 — Hệ thống Phân tán (Distributed Systems)  
**Sinh viên thực hiện:** Phạm Tuấn Kiệt — **MSSV:** N23DCCN034  
**Bài tập:** Bài 1 Giữa kỳ (`INT1405-Lab04-LeaderElection`) — *Distributed Leader Election Simulator*

---

## 1. Tổng quan Kiến trúc Hệ thống

Hệ thống mô phỏng một cụm phân tán gồm **5 tiến trình/nút độc lập** (`P1`, `P2`, `P3`, `P4`, `P5`) giao tiếp hoàn toàn qua **TCP Socket thật** trên địa chỉ loopback `127.0.0.1` với 5 cổng riêng biệt (`5001`–`5005`), sử dụng **100% thư viện chuẩn Python 3** (`socket`, `threading`, `struct`, `json`, `enum`, `dataclasses`, `unittest`). Mỗi nút sở hữu một định danh duy nhất `node_id` $\in \{1, 2, 3, 4, 5\}$ đóng vai trò thứ tự ưu tiên; nút sống có `node_id` cao nhất được chọn làm **Coordinator (Leader)**.

```mermaid
flowchart LR
    P1["P1 (127.0.0.1:5001)<br/>Follower"]
    P2["P2 (127.0.0.1:5002)<br/>Follower"]
    P3["P3 (127.0.0.1:5003)<br/>Follower"]
    P4["P4 (127.0.0.1:5004)<br/>Follower -> New Leader"]
    P5["P5 (127.0.0.1:5005)<br/>Initial Leader (Crash/Recover)"]

    P1 <-->|TCP JSON Frame| P5
    P2 <-->|TCP JSON Frame| P5
    P3 <-->|TCP JSON Frame| P5
    P4 <-->|TCP JSON Frame| P5
    P2 -.->|ELECTION| P3
    P2 -.->|ELECTION| P4
    P4 -.->|COORDINATOR| P1
    P4 -.->|COORDINATOR| P2
    P4 -.->|COORDINATOR| P3
```

### 1.1. Tầng Truyền tải & Đóng gói Bản tin (`bully/protocol.py`)
TCP là giao thức hướng luồng byte (byte-stream), không tự bảo toàn ranh giới bản tin. Do đó, hệ thống áp dụng kỹ thuật **Length-Prefixed JSON Framing**:
- **Header (4 byte, `!I` — unsigned big-endian integer):** độ dài phần payload JSON (giới hạn an toàn 64 KiB).
- **Body (UTF-8 JSON):** gồm các trường `type`, `sender_id`, `timestamp`, `payload`.
- **5 loại bản tin chuẩn:** `HEARTBEAT`, `HEARTBEAT_ACK`, `ELECTION`, `OK`, `COORDINATOR`.

### 1.2. Mô hình Đa luồng của mỗi Nút (`bully/node.py`)
Mỗi `BullyNode` vận hành độc lập với các thành phần đồng bộ bằng `threading.Lock` và `threading.Event`:
1. **Listener Thread:** lắng nghe trên TCP server socket (`SO_REUSEADDR`), chấp nhận kết nối đến và giao cho worker xử lý không chặn (non-blocking dispatch).
2. **Heartbeat Thread:** chạy định kỳ mỗi $T_{\text{hb}}$ giây để gửi `HEARTBEAT` tới `leader_id` hiện tại. Nếu gặp lỗi kết nối (`ConnectionRefusedError` / `socket.timeout`) liên tiếp `max_missed_heartbeats` lần, nút tự động kích hoạt bầu cử.
3. **Election Worker Thread:** thực thi thuật toán Bully với hai bộ định thời then chốt:
   - $T_{\text{ok}}$ (`election_timeout`): thời gian tối đa chờ phản hồi `OK` từ các nút có ID cao hơn.
   - $T_{\text{coord}}$ (`coordinator_timeout`): thời gian tối đa chờ bản tin `COORDINATOR` sau khi đã nhận `OK` (tránh treo vĩnh viễn nếu nút ID cao hơn bị sập giữa chừng).

---

## 2. Máy Trạng thái & Đặc tả Giao thức Bully

Mỗi nút tuân thủ máy trạng thái hữu hạn (FSM) gồm 4 trạng thái (`NodeState`):

```mermaid
stateDiagram-v2
    [*] --> STOPPED
    STOPPED --> ACTIVE : start() / bind TCP
    ACTIVE --> ELECTION_IN_PROGRESS : Heartbeat Timeout / Recv ELECTION / Recovery
    ELECTION_IN_PROGRESS --> ACTIVE : Timeout T_ok (no OK) -> Broadcast COORDINATOR
    ELECTION_IN_PROGRESS --> WAITING_COORDINATOR : Recv OK from higher ID
    WAITING_COORDINATOR --> ACTIVE : Recv COORDINATOR (set new leader)
    WAITING_COORDINATOR --> ELECTION_IN_PROGRESS : Timeout T_coord -> Retry Election
    ACTIVE --> STOPPED : crash() / close socket
    ELECTION_IN_PROGRESS --> STOPPED : crash()
    WAITING_COORDINATOR --> STOPPED : crash()
```

### Diễn biến giao thức khi `P5` sập
1. **Phát hiện lỗi (Failure Detection):** `P5` đóng socket TCP (`crash()`). Luồng heartbeat của `P2` ghi nhận 2 lần ping lỗi liên tiếp và phát hiện Leader không phản hồi.
2. **Khởi xướng bầu cử:** `P2` chuyển sang `ELECTION_IN_PROGRESS` và gửi song song `ELECTION` tới tất cả nút có ID lớn hơn: `P3`, `P4`, `P5`.
3. **Áp đảo từ nút lớn hơn (Bully Step):** `P3` và `P4` nhận `ELECTION` từ `P2`, lập tức trả về `OK` cho `P2` đồng thời tự khởi chạy bầu cử của riêng mình (`P3 -> P4, P5`; `P4 -> P5`). `P2` nhận `OK` và lùi về trạng thái `WAITING_COORDINATOR`.
4. **Xác lập Leader mới:** `P4` gửi `ELECTION` tới `P5` nhưng không nhận được `OK` sau $T_{\text{ok}}$. `P4` tuyên bố thắng cử (`NEW LEADER!`), cập nhật `leader_id = 4` và quảng bá `COORDINATOR` tới `P1, P2, P3`.
5. **Hội tụ (Convergence):** `P1, P2, P3` nhận `COORDINATOR`, cập nhật `leader_id = 4`, quay lại `ACTIVE` và chuyển hướng heartbeat sang `P4`.

---

## 3. Phân tích Độ phức tạp Thông điệp & So sánh với Ring Algorithm

Giả sử cụm có $N$ nút ($P_1, P_2, \dots, P_N$) và Leader hiện tại $P_N$ vừa bị sập.

### 3.1. Trường hợp Tốt nhất — Best Case: $O(N)$
Xảy ra khi nút có ID cao thứ nhì ($P_{N-1}$, trong bài là `P4`) là nút **đầu tiên** phát hiện $P_N$ sập:
- $P_{N-1}$ gửi 1 bản tin `ELECTION` tới $P_N$ (thất bại/timeout sau $T_{\text{ok}}$).
- $P_{N-1}$ tự thắng cử và quảng bá `COORDINATOR` tới $N - 2$ nút còn lại (`P1..P3`).
- **Tổng số thông điệp:** $1 + (N - 2) = N - 1 = O(N)$ (với $N=5$: 1 `ELECTION` + 3 `COORDINATOR` = **4 thông điệp**).
- Tương tự, khi $P_5$ hồi phục, $P_5$ không có nút lớn hơn nên chỉ gửi $N - 1 = 4$ bản tin `COORDINATOR` ($O(N)$).

### 3.2. Trường hợp Xấu nhất — Worst Case: $O(N^2)$
Xảy ra khi nút có ID nhỏ nhất ($P_1$) phát hiện $P_N$ sập trước tiên:
- $P_1$ gửi `ELECTION` tới $N-1$ nút ($P_2 \dots P_N$); có $N-2$ nút sống trả về `OK`.
- Sau đó $P_2$ gửi `ELECTION` tới $N-2$ nút ($P_3 \dots P_N$); có $N-3$ nút sống trả về `OK`.
- Tổng quát, nút $P_k$ ($1 \le k \le N-1$) gửi $N - k$ bản tin `ELECTION` và nhận $N - k - 1$ bản tin `OK`:
  $$M_{\text{ELECTION}} = \sum_{k=1}^{N-1} (N - k) = \frac{N(N-1)}{2}, \qquad M_{\text{OK}} = \sum_{k=1}^{N-1} (N - k - 1) = \frac{(N-1)(N-2)}{2}$$
- Cuối cùng $P_{N-1}$ gửi $N - 2$ bản tin `COORDINATOR`.
- **Tổng số thông điệp:**
  $$M_{\text{worst}} = \frac{N(N-1)}{2} + \frac{(N-1)(N-2)}{2} + (N-2) = N^2 - N - 1 = O(N^2)$$
  Với $N = 5$: $M_{\text{worst}} = 10 + 6 + 3 = \mathbf{19}$ thông điệp (khớp hoàn toàn với thống kê đo thực tế từ Scenario 1).

### 3.3. So sánh Bully Algorithm và Ring Algorithm

| Tiêu chí | Bully Algorithm (Triển khai) | Ring Algorithm (So sánh) |
| :--- | :--- | :--- |
| **Cấu trúc mạng** | Kết nối đầy đủ (Fully-connected mesh), mọi nút biết địa chỉ các nút còn lại | Vòng logic (Logical Ring), mỗi nút chỉ cần biết nút kế tiếp (successor) |
| **Độ phức tạp thông điệp** | Best: $O(N)$; Worst: $O(N^2)$ | Cố định $2N = O(N)$ cho 1 vòng `ELECTION` + 1 vòng `COORDINATOR` |
| **Độ trễ hội tụ (Latency)** | Thấp (truyền song song tới các nút lớn hơn, ~1–2 RTT + $T_{\text{ok}}$) | Cao hơn (tuần tự qua từng hop quanh vòng, tối thiểu $2N$ hop) |
| **Khả năng chịu lỗi đồng thời** | Tốt — bỏ qua các nút chết song song mà không cần sửa topology | Nhạy cảm hơn — phải duy trì/bỏ qua nút chết kế tiếp để tránh đứt vòng |
| **Ứng xử khi Leader cũ hồi phục** | Tự động chiếm lại quyền Leader (Usurpation / "Bully") | Không bắt buộc chiếm lại ngay trừ khi khởi chạy vòng bầu cử mới |

---

## 4. Phân tích các Tình huống Biên (Edge Cases) & Khả năng Chịu lỗi

1. **Bầu cử đồng thời (Concurrent Elections):**  
   Khi nhiều Follower (ví dụ `P1`, `P2`, `P3`) cùng phát hiện `P5` sập tại cùng thời điểm, nguy cơ là các luồng chồng chéo làm phát sinh bầu cử lặp vô hạn. Hệ thống xử lý bằng cơ chế **trạng thái bảo vệ có khóa (`_state_lock`)** kết hợp biến `_election_epoch`: mỗi nút chỉ cho phép 1 phiên bầu cử hoạt động tại một thời điểm (`start_election()` trả `False` nếu đang ở `ELECTION_IN_PROGRESS` hoặc `WAITING_COORDINATOR`). Kết quả kiểm thử (`test_concurrent_elections_converge_without_split_brain`) chứng minh toàn cụm hội tụ duy nhất về `P4`.

2. **Leader cũ `P5` hồi phục (Old Leader Recovery):**  
   Theo đặc tả Garcia-Molina, khi `P5` khởi động lại (`recover_node(5)`), nó tự gọi `start_election(reason="recovery")`. Do không tồn tại nút nào có ID lớn hơn `5`, `P5` ngay lập tức quảng bá `COORDINATOR` tới `P1..P4`. Nút `P4` nhận `COORDINATOR` từ ID cao hơn sẽ tự động hạ cấp từ `LEADER` xuống `FOLLOWER`, tránh hoàn toàn tình trạng 2 Leader song song.

3. **Nút ứng viên sập giữa chừng sau khi gửi `OK`:**  
   Nếu `P4` kịp gửi `OK` cho `P2` và `P3` nhưng bị sập trước khi kịp phát `COORDINATOR`, thì `P2` và `P3` đang ở trạng thái `WAITING_COORDINATOR` sẽ hết hạn bộ định thời $T_{\text{coord}}$ (`coordinator_timeout`), tự động chuyển về `ACTIVE` và khởi động lại bầu cử để chọn `P3`.

4. **Sập dây chuyền (Cascading Failures):**  
   Khi `P5` sập (`P4` lên thay), rồi `P4` tiếp tục sập, luồng heartbeat đã tự động chuyển hướng sang `P4` trước đó nên sẽ phát hiện `P4` chết và bầu `P3` làm Leader mới (được kiểm chứng bởi `test_cascading_crash_p5_and_p4_elects_p3`).

5. **Giới hạn thực tế — Phân mảnh mạng (Network Partition / Split-Brain):**  
   Bully Algorithm giả định mô hình mạng **đồng bộ (Synchronous)** và không có phân mảnh mạng. Nếu mạng bị chia cắt thành hai phân vùng `{P1, P2, P3}` và `{P4, P5}`, mỗi phân vùng sẽ bầu ra một Leader riêng (`P3` và `P5`), gây ra hiện tượng **Split-Brain**. Trong hệ thống thực tế (như Raft, Paxos, ZooKeeper), vấn đề này được khắc phục bằng **Quorum ($\lfloor N/2 \rfloor + 1$ phiếu)** và **Term / Fencing Token**, đảm bảo tối đa chỉ có một phân vùng đa số được quyền bầu Leader.
