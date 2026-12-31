# INT1405 — Bài tập Giữa kỳ — Chương 04: Distributed Leader Election Simulator (Bully Algorithm)

## Thông tin chung (Nhóm A)
- **Trường:** Khoa Công nghệ Thông tin 2, Học viện Công nghệ Bưu chính Viễn thông - Phân viện Thành phố Hồ Chí Minh
- **Môn học phần:** INT1405 — Hệ thống Phân tán (Distributed Systems)
- **Họ và tên sinh viên:** Phạm Tuấn Kiệt
- **Mã sinh viên:** N23DCCN034
- **Email trường cung cấp:** n23dccn034@student.ptithcm.edu.vn
- **Lưu ý tài khoản Git:** Repo được tạo bằng email cá nhân; mọi liên lạc học vụ sử dụng email trường nêu trên theo đúng quy định.

---

## Mô tả bài tập (Nhóm B)

- **Phân nhóm:** `Group 2 - Midterm Exam Labs` — **Lecture 04: Coordination & Leader Election (10 điểm)**
- **Tên đề bài chính thức:** *Distributed Leader Election Simulator*
- **Yêu cầu cốt lõi:** Xây dựng hệ thống mô phỏng cụm phân tán gồm **5 tiến trình/nút (`P1..P5`)** giao tiếp qua **TCP Socket thật** trên `127.0.0.1` (5 cổng riêng biệt `5001..5005`) bằng **100% thư viện chuẩn Python 3** (không dùng thư viện ngoài), cài đặt đầy đủ thuật toán bầu cử **Bully Algorithm** kèm phát hiện lỗi tự động bằng Heartbeat, tiêm lỗi sập Leader `P5`, kịch bản hồi phục `P5` và bầu cử đồng thời.

### Đối chiếu tiêu chí chấm điểm (Rubric — 10 điểm)

| Tiêu chí Rubric | Trọng số | Triển khai thực tế trong Repo |
| :--- | :---: | :--- |
| **1. Election Protocol Logic** | **40%** | Máy trạng thái chuẩn Bully (`ACTIVE`, `ELECTION_IN_PROGRESS`, `WAITING_COORDINATOR`, `STOPPED`) và trao đổi bản tin `ELECTION`, `OK`, `COORDINATOR` đóng gói JSON length-prefixed qua TCP Socket thật (`bully/protocol.py`, `bully/node.py`). |
| **2. Automated Failure Detection** | **30%** | Luồng `HEARTBEAT` / `HEARTBEAT_ACK` định kỳ từ Follower tới Leader; tự động phát hiện timeout khi tiêm lỗi sập `P5`, kích hoạt bầu cử và hội tụ chọn `P4` làm Leader mới; hỗ trợ `P5` hồi phục chiếm lại quyền Leader và bầu cử đồng thời. |
| **3. Execution Trace Output** | **20%** | Bộ ghi log đồng bộ đa luồng (`bully/logger.py`) xuất trace chuẩn định dạng slide ra đồng thời Console và file `logs/election_trace.log`. |
| **4. Design Report** | **10%** | Báo cáo kỹ thuật ~2 trang A4 tại [`DESIGN_REPORT.md`](DESIGN_REPORT.md) phân tích kiến trúc, máy trạng thái, độ phức tạp thông điệp ($O(N^2)$ worst case vs $O(N)$ best case), so sánh với Ring Algorithm và các edge cases. |

---

## Cấu trúc thư mục & Kiến trúc hệ thống

```text
INT1405-Lab04-LeaderElection/
├── .gitignore                        # Cấu hình loại trừ cache/IDE/venv
├── README.md                         # Tài liệu hướng dẫn, Nhóm A+B, demo & minh chứng
├── DESIGN_REPORT.md                  # Báo cáo thiết kế (~2 trang A4)
├── run_demo.py                       # Script chạy demo tự động (Scenarios 1-3) & CLI thủ công
├── run_node.py                       # Script chạy từng nút độc lập trên 5 cửa sổ terminal riêng
├── bully/
│   ├── __init__.py                   # Export các lớp cốt lõi
│   ├── config.py                     # Cấu hình cụm P1..P5 (127.0.0.1:5001..5005) & timers
│   ├── protocol.py                   # Length-prefixed JSON framing & TCP send/recv helpers
│   ├── logger.py                     # TraceLogger đồng bộ ghi Console + logs/election_trace.log
│   ├── node.py                       # BullyNode: TCP Server, Heartbeat, Bully FSM
│   └── cluster.py                    # ClusterSimulator: quản lý cụm, crash/recover, metrics
├── tests/
│   ├── __init__.py
│   └── test_bully.py                 # 7 unit & integration tests (unittest)
├── logs/
│   └── election_trace.log            # File log sinh ra từ lần chạy thực tế
└── screenshots/
    ├── 01_bully_election_trace.png   # Minh chứng P5 sập -> P4 thắng cử
    └── 02_recovery_and_tests.png     # Minh chứng P5 hồi phục & kết quả 7/7 unit tests
```

### Sơ đồ luồng bầu cử khi `P5` sập

```mermaid
sequenceDiagram
    participant P1 as P1 (:5001)
    participant P2 as P2 (:5002)
    participant P3 as P3 (:5003)
    participant P4 as P4 (:5004)
    participant P5 as P5 (:5005 - Leader)

    Note over P5: Active Leader P5 terminated (TCP socket closed)
    P2--xP5: HEARTBEAT (Timeout / ConnectionRefused)
    Note over P2: Timeout detected! Initiating Election...
    P2->>P3: ELECTION
    P2->>P4: ELECTION
    P2--xP5: ELECTION
    P3-->>P2: OK
    P4-->>P2: OK
    P3->>P4: ELECTION
    P3--xP5: ELECTION
    P4-->>P3: OK
    P4--xP5: ELECTION (Timeout T_ok -> NEW LEADER!)
    P4->>P1: COORDINATOR (Leader = P4)
    P4->>P2: COORDINATOR (Leader = P4)
    P4->>P3: COORDINATOR (Leader = P4)
```

> Xem phân tích chi tiết kiến trúc, máy trạng thái FSM, độ phức tạp $O(N^2)$ vs $O(N)$ và các edge cases tại [`DESIGN_REPORT.md`](DESIGN_REPORT.md).

---

## Hướng dẫn cài đặt & Kịch bản demo thủ công từng bước

### 1. Yêu cầu môi trường
- **Python 3.10+** (khuyến nghị Python 3.11–3.13).
- **Không cần cài đặt thêm thư viện ngoài** (`pip install` không bắt buộc — 100% Python 3 Standard Library).

### 2. Chạy bộ kiểm thử tự động (Unit & Integration Tests)
```bash
python -m unittest discover -s tests -v
```
Bộ test kiểm chứng 7 kịch bản trên TCP socket thật: đóng gói frame TCP, trạng thái khởi tạo cụm, tự động phát hiện `P5` sập và bầu `P4` kèm file trace, `P5` hồi phục chiếm lại quyền Leader, bầu cử đồng thời (`P1, P2, P3`), và sập dây chuyền (`P5` → `P4` → `P3`).

### 3. Chạy Demo tự động (Ghi trace vào `logs/election_trace.log`)
```bash
# Chạy đầy đủ Scenario 1 (P5 sập -> P4 thắng) & Scenario 2 (P5 hồi phục)
python run_demo.py

# Hoặc chạy riêng từng kịch bản:
python run_demo.py --scenario 1
python run_demo.py --scenario 2
python run_demo.py --scenario 3   # Bầu cử đồng thời (P1 & P2)
```

### 4. Kịch bản Demo thủ công từng bước (Interactive CLI)
Chạy lệnh sau để điều khiển cụm trực tiếp bằng tay:
```bash
python run_demo.py --interactive
```
Thực hiện lần lượt các lệnh sau trên dấu nhắc `bully>`:
1. `status` — Kiểm tra cả 5 nút `P1..P5` đang `ACTIVE` trên cổng `5001..5005`, `P5` là `LEADER`.
2. `crash 5` — Đóng TCP socket của `P5` (tiêm lỗi sập Leader). Chờ ~1.5 giây để quan sát Follower tự động phát hiện timeout, trao đổi `ELECTION` / `OK` và `P4` phát `COORDINATOR`.
3. `status` — Xác nhận `P5` ở trạng thái `CRASHED`, `P4` trở thành `LEADER`, và `P1..P3` đều cập nhật `Leader=P4`.
4. `recover 5` — Khởi động lại `P5`. Quan sát `P5` tự khởi xướng bầu cử hồi phục và phát `COORDINATOR` để giành lại quyền `LEADER` (P4 hạ cấp về `FOLLOWER`).
5. `crash 5` rồi `crash 4` — Kiểm tra kịch bản sập dây chuyền: cụm tự động bầu `P3` làm Leader mới.
6. `metrics` — Xem thống kê số bản tin `ELECTION`, `OK`, `COORDINATOR` đã gửi.
7. `quit` — Dừng toàn bộ 5 nút và giải phóng các cổng TCP.

### 5. (Tùy chọn) Chạy 5 tiến trình độc lập trên 5 cửa sổ Terminal
```bash
# Mở 5 terminal riêng biệt và chạy lần lượt:
python run_node.py --id 5
python run_node.py --id 4
python run_node.py --id 3
python run_node.py --id 2
python run_node.py --id 1
```
Nhấn `Ctrl+C` tại terminal của `P5` để giả lập tiến trình Leader bị chấm dứt đột ngột, quan sát `P1..P4` tự động bầu `P4`. Sau đó chạy lại `python run_node.py --id 5 --recover` để quan sát `P5` giành lại quyền Leader.

---

## Ảnh chụp màn hình minh chứng

### 1. Trace bầu cử Bully khi `P5` sập và `P4` thắng cử
![Trace bầu cử Bully khi P5 sập và P4 thắng cử](screenshots/01_bully_election_trace.png)

### 2. Kịch bản `P5` hồi phục (Re-election) & Kết quả 7/7 Unit Tests
![Kịch bản P5 hồi phục và kết quả Unit Tests](screenshots/02_recovery_and_tests.png)
