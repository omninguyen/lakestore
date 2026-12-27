# Quy trình làm việc

Checklist cho mọi công việc:

- [ ] Đưa plan cho người dùng review trước khi làm.
- [ ] Chỉ bắt đầu làm sau khi người dùng đã duyệt plan.
- [ ] Đối chiếu với chuẩn S3 API theo tài liệu của AWS
      (https://docs.aws.amazon.com/AmazonS3/latest/API/) khi thiết kế và khi viết code.
- [ ] Tham khảo cách triển khai của SeaweedFS (`weed/s3api`) để tiết kiệm thời gian,
      nhưng chỉ lấy phần thuộc chuẩn AWS S3. Repo này chỉ cần native S3 API, nên bỏ
      những phần SeaweedFS phải xử lý thêm để hỗ trợ file system (filer, chuẩn hóa
      key như gộp `a//b` thành `a/b`, thư mục, mount...). Chỗ nào SeaweedFS khác tài
      liệu AWS thì theo AWS.
- [ ] Đưa code lên `main` luôn qua pull request (`main` có bật bảo vệ), không tự ý
      push thẳng lên `main`.
- [ ] Tiêu đề PR, mô tả PR và commit message ngắn gọn, súc tích. Tiêu đề PR và commit
      message có tiền tố module, ví dụ `s3api: add GetObject routing`.
- [ ] Người dùng là tác giả chính của commit, Claude là đồng tác giả
      (`Co-Authored-By`). Không để link session trong commit message và mô tả PR.
      Dùng địa chỉ noreply của GitHub, không dùng email thật:

      ```bash
      git config author.name "Nguyễn Lộc Phúc"
      git config author.email "112325531+omninguyen@users.noreply.github.com"
      ```
- [ ] Không đưa file `.md` vào nhánh `main` cho tới khi người dùng cho phép. Không đưa
      `deploy/` vào `main`, vì chỉ dùng để dev và test.
      Không merge thẳng nhánh develop vào `main`. Khi mở pull request, tạo nhánh
      riêng từ `main` không chứa hai phần này:

      ```bash
      git fetch origin main
      git switch -c <nhánh-pr> origin/main
      git diff --binary origin/main...<nhánh-develop> -- . ':(exclude)*.md' ':(exclude)deploy' | git apply --index
      ```
