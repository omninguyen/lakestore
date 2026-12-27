# Quy trình làm việc

Checklist cho mọi công việc:

- [ ] Đưa plan cho người dùng review trước khi làm.
- [ ] Chỉ bắt đầu làm sau khi người dùng đã duyệt plan.
- [ ] Đối chiếu với chuẩn S3 API theo tài liệu của AWS
      (https://docs.aws.amazon.com/AmazonS3/latest/API/) khi thiết kế và khi viết code.
- [ ] Không đưa file `.md` vào nhánh `main` cho tới khi người dùng cho phép.
      Không merge thẳng nhánh develop vào `main`. Khi người dùng yêu cầu mở pull
      request, tạo nhánh riêng từ `main` chỉ chứa thay đổi không phải `.md`:

      ```bash
      git fetch origin main
      git switch -c <nhánh-pr> origin/main
      git diff --binary origin/main...<nhánh-develop> -- . ':(exclude)*.md' | git apply --index
      ```
