# SeaweedFS cho môi trường thử nghiệm

Một master và một volume server (SeaweedFS 4.59), dùng làm storage backend tạm
thời khi thử nghiệm S3 gateway (control plane, Go) và RDMA (data plane). Không
chạy filer hay S3 gateway có sẵn của SeaweedFS.

## Chạy

```bash
docker compose -f deploy/seaweedfs/docker-compose.yml up -d --wait
```

| Server | HTTP             | gRPC              |
| ------ | ---------------- | ----------------- |
| master | `127.0.0.1:9333` | `127.0.0.1:19333` |
| volume | `127.0.0.1:8080` | `127.0.0.1:18080` |

Hai server không có xác thực nên mặc định chỉ mở trên loopback. Để truy cập từ
máy khác, đặt `SEAWEEDFS_HOST_IP` thành IP của interface tương ứng:

```bash
SEAWEEDFS_HOST_IP=10.0.0.5 docker compose -f deploy/seaweedfs/docker-compose.yml up -d --wait
```

## Kiểm tra ghi và đọc

```bash
fid=$(curl -s http://127.0.0.1:9333/dir/assign | sed 's/.*"fid":"\([^"]*\)".*/\1/')
curl -F file=@README.md "http://127.0.0.1:8080/$fid"
curl "http://127.0.0.1:8080/$fid"
```

## Dừng

```bash
docker compose -f deploy/seaweedfs/docker-compose.yml down
```

Dữ liệu nằm trong hai Docker volume và vẫn còn sau lệnh trên. Thêm `-v` để xóa
luôn dữ liệu.

## Lưu ý khi viết gateway và data plane

- **Địa chỉ volume server:** `/dir/assign` và `/dir/lookup` trả về cả `url`
  (`volume:8080`, chỉ dùng được trong network `lakestore`) và `publicUrl` (dùng
  từ host). Gateway chạy trong container thì dùng `url`, chạy trực tiếp trên
  host thì dùng `publicUrl`.
- **Master khởi động lại:** `/dir/assign` trả 503 thêm khoảng 10 giây sau khi
  container đã healthy, vì master đang nạp lại topology. Gateway cần retry.
- **Kích thước:** mỗi needle tối đa 256 MB, nên object lớn hơn phải chia chunk.
- **File dữ liệu:** container khác có thể mount volume `lakestore-volume-data`
  (nên để read-only) để đọc trực tiếp các file `.dat` và `.idx`.
