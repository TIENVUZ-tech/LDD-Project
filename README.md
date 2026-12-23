# `sbpipe` — Concurrent FIFO Pipe Character Device Driver

Bài tập lớn cuối học phần **Lập trình điều khiển thiết bị** (Học kỳ I, Năm học 2026–2027) — Trường Đại học Công nghệ, ĐHQGHN.  
**Sinh viên thực hiện:** Vũ Văn Tiến (`23020873`)  
**Giảng viên hướng dẫn:** TS. Hoàng Gia Hưng

---

## 1. Tổng quan

`sbpipe.ko` được phát triển từ driver `simplebuf.c` (Lab 4–5) thành một character device hỗ trợ đọc/ghi đồng thời đa luồng theo ngữ nghĩa pipe (luồng byte FIFO):

- Quản lý hai thiết bị độc lập `/dev/sbpipe0` và `/dev/sbpipe1` (cấp phát số major động qua `alloc_chrdev_region()`, đăng ký `cdev`, `class_create()`, `device_create()`).
- Mỗi thiết bị sở hữu ring buffer cấp phát động riêng bằng `kvmalloc()` (`capacity` byte, tham số module chỉ đọc `0444`, mặc định `4096`, hợp lệ trong khoảng `64..16777216`), `struct mutex` riêng và hai wait queue riêng (`read_q`, `write_q`).
- Ngữ nghĩa luồng tuần tự (stream): `open()` gọi `stream_open()`, mọi lời gọi `lseek()`/`pread()`/`pwrite()` trả về `-ESPIPE`.
- Các hành vi được hỗ trợ và kiểm chứng:
  - Đọc/ghi chặn (blocking I/O) theo thứ tự FIFO và trả EOF (`0`) khi bộ đệm rỗng và không còn tiến trình ghi nào mở thiết bị.
  - Ghi nguyên tử tối đa `64` byte: lưu trọn vẹn một lần, không chia nhỏ và không xen kẽ với tiến trình ghi khác; yêu cầu `> 64` byte ghi tối đa số chỗ trống hiện có và trả về số byte đã ghi.
  - Chế độ không chặn `O_NONBLOCK` (trả `-EAGAIN` thay vì ngủ).
  - Ngắt bởi tín hiệu khi đang ngủ (trả `-ERESTARTSYS`).
  - An toàn vùng nhớ người dùng: con trỏ không hợp lệ trả `-EFAULT` và giữ nguyên trạng thái bộ đệm.
  - Hỗ trợ `poll()` (`EPOLLIN | EPOLLRDNORM`, `EPOLLOUT | EPOLLWRNORM`, `EPOLLHUP`).
  - Bảo vệ `rmmod` khi còn file mở (`.owner = THIS_MODULE` trên `cdev` và `file_operations`) và thu hồi sạch tài nguyên khi gỡ.

---

## 2. Nền tảng biên dịch và thực thi

- **Môi trường biên dịch module (Host):** Ubuntu trên WSL2 (`x86-64`), cây mã nguồn nhân tại `~/linux-5.15.163`, trình biên dịch `gcc-12` (tự động chọn trong `Makefile` để khớp với phiên bản biên dịch nhân guest).
- **Môi trường kiểm thử (Guest):** Máy ảo QEMU `x86-64` chạy nhân Linux `5.15.163-edu` (kích hoạt `SMP`, `mod_unload`, `CONFIG_SLUB_DEBUG=y`, khuyến nghị `-smp 6`; yêu cầu tối thiểu `≥ 2` CPU).

---

## 3. Cấu trúc kho lưu trữ

```text
LDD-Project/
├── Makefile                        # Biên dịch sbpipe.ko, bộ test user-space, chế độ BUG_NOLOCK=1
├── README.md                       # Hướng dẫn biên dịch, nạp/gỡ module và chạy kiểm thử
├── .clang-format                   # Quy tắc định dạng mã nguồn C
├── .gitignore                      # Bỏ qua tệp sinh ra khi biên dịch (.ko, .o, binaries)
├── src/
│   └── sbpipe.c                    # Mã nguồn kernel module sbpipe
├── tests/
│   ├── sbpipe_test_common.h        # Khung gói tin 64B tự kiểm chứng, CRC32 IEEE 802.3, bộ đếm thời gian
│   ├── test_sbpipe.c               # Bộ kiểm thử chức năng và đồng thời (TC-03..TC-14, --check-capacity)
│   └── stress_sbpipe.c             # Stress test đa luồng (mặc định 6W+6R, 300s, sliding-window bitset)
├── scripts/
│   └── run_test.sh                 # Kịch bản chạy toàn bộ kiểm thử & quét dmesg (exit 0 = Đạt)
└── logs/
    ├── test_run_final.log          # Nhật ký nguyên bản phiên kiểm thử chuẩn (6 CPU, 300s)
    ├── dmesg_final.log             # Nhật ký dmesg nguyên bản của phiên kiểm thử chuẩn
    ├── bug_injection.log           # Nhật ký phiên kiểm chứng phát hiện lỗi TC-18 (BUG_NOLOCK=1)
    └── dmesg_bug_injection.log     # Nhật ký dmesg của phiên kiểm chứng TC-18
```

---

## 4. Hướng dẫn biên dịch, nạp/gỡ module và triển khai

### 4.1. Biên dịch kernel module (trên WSL Ubuntu)

```bash
# Biên dịch module sbpipe.ko (mặc định KDIR=~/linux-5.15.163, tự chọn gcc-12 nếu có)
make clean && make module

# Hoặc chỉ định rõ đường dẫn cây mã nguồn nhân
make module KDIR=$HOME/linux-5.15.163

# Kiểm tra thông tin module sau khi biên dịch
modinfo ./sbpipe.ko
```

### 4.2. Chuyển mã nguồn sang máy ảo QEMU và biên dịch bộ kiểm thử

Khởi động QEMU với nhiều CPU (ví dụ `-smp 6`), sau đó sao chép `sbpipe.ko`, `tests/`, `scripts/` và `Makefile` sang guest qua SCP:

```bash
scp -P 2222 -r sbpipe.ko tests scripts Makefile tienvv@localhost:~/sbpipe/
```

Trong máy ảo QEMU guest:

```bash
cd ~/sbpipe
chmod +x scripts/run_test.sh

# Nếu guest có cài make:
make tests

# Hoặc biên dịch trực tiếp bằng gcc:
gcc -std=c11 -D_POSIX_C_SOURCE=200809L -D_DEFAULT_SOURCE -O2 \
    -Wall -Wextra -Wshadow -Wconversion -Wsign-conversion \
    -Wstrict-prototypes -Wmissing-prototypes -Wundef -Wformat=2 -Werror -pthread \
    -o tests/test_sbpipe tests/test_sbpipe.c
gcc -std=c11 -D_POSIX_C_SOURCE=200809L -D_DEFAULT_SOURCE -O2 \
    -Wall -Wextra -Wshadow -Wconversion -Wsign-conversion \
    -Wstrict-prototypes -Wmissing-prototypes -Wundef -Wformat=2 -Werror -pthread \
    -o tests/stress_sbpipe tests/stress_sbpipe.c
```

> Nếu biên dịch cả module lẫn chương trình kiểm thử trực tiếp trên cùng một máy có sẵn kernel headers, chỉ cần chạy `make`.

### 4.3. Nạp và gỡ module thủ công (trong QEMU guest)

```bash
# Nạp module với dung lượng mặc định (capacity=4096) hoặc tùy chỉnh (>= 64 byte)
sudo insmod ./sbpipe.ko
# Hoặc: sudo insmod ./sbpipe.ko capacity=1024

# Kiểm tra thiết bị tự động tạo và tham số module
ls -l /dev/sbpipe0 /dev/sbpipe1
cat /sys/module/sbpipe/parameters/capacity
dmesg | tail -n 5

# Gỡ module (sẽ bị từ chối nếu còn tiến trình đang mở /dev/sbpipe*)
sudo rmmod sbpipe
```

---

## 5. Hướng dẫn chạy bộ kiểm thử

### 5.1. Chạy toàn bộ bộ kiểm thử chuẩn (chế độ đầy đủ: 6W + 6R trong 300 giây)

```bash
sudo ./scripts/run_test.sh | tee logs/test_run_final.log
```

- Kịch bản kiểm tra `nproc >= 2`, chạy tuần tự `TC-02`, `TC-01`, `TC-03..TC-14`, `TC-16` (6 writer + 6 reader trong 300 giây), `TC-15` (`rmmod`) và `TC-17` (kiểm tra `dmesg`).
- Toàn bộ nhật ký `dmesg` nguyên bản được lưu tự động tại `logs/dmesg_final.log`.
- Mã thoát là `0` khi và chỉ khi toàn bộ test đạt và `dmesg` không chứa các dấu hiệu lỗi nhân (`Oops`, `BUG:`, `WARNING:`, `Call Trace`, `KASAN`, `UBSAN`, `lockdep`, `possible deadlock`, `sleeping function`, `INFO: task .* blocked`).

### 5.2. Chạy nhanh hoặc tùy chỉnh tham số stress test

```bash
# Chế độ nhanh (6W + 6R trong 65 giây)
sudo ./scripts/run_test.sh --quick

# Tùy chỉnh số luồng và thời gian chạy
STRESS_WRITERS=6 STRESS_READERS=6 STRESS_DURATION=300 sudo -E ./scripts/run_test.sh

# Chạy trực tiếp stress_sbpipe trên từng thiết bị (ví dụ stress song song 2 thiết bị)
sudo ./tests/stress_sbpipe -d /dev/sbpipe0 -w 4 -r 4 -t 60 &
sudo ./tests/stress_sbpipe -d /dev/sbpipe1 -w 4 -r 4 -t 60 &
wait
```

### 5.3. Kiểm chứng phát hiện lỗi với bản cố ý bỏ khóa (`TC-18`)

Biên dịch phiên bản driver bỏ khóa `mutex` trong `sbpipe_read()` và `sbpipe_write()`:

```bash
# Trên máy biên dịch kernel (WSL):
make clean && make module BUG_NOLOCK=1

# Chuyển sbpipe.ko bản lỗi sang QEMU guest rồi chạy:
sudo bash -c './scripts/run_test.sh --bug-test 2>&1' | tee logs/bug_injection.log
```

Kịch bản sẽ chạy bộ kiểm thử trên bản lỗi, lưu `dmesg` tại `logs/dmesg_bug_injection.log`, ghi nhận các test thất bại (`TC-10`, `TC-12`, `TC-13`, `TC-16`) và báo `[PASS] TC-18 - Bug detected on BUG_NOLOCK build`.
