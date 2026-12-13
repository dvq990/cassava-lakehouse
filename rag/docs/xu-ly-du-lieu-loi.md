---
title: Xử lý dữ liệu lỗi và dữ liệu bị cách ly
version: 2026.1
effective: 2026-09-01
---
# Xử lý dữ liệu lỗi và dữ liệu bị cách ly

> Tài liệu mẫu cho dự án demo.

## Khi nào dữ liệu bị cách ly
Phiếu cân bị đưa vào bảng cách ly (quarantine) khi thiếu thông tin bắt buộc, có giá trị không đọc được như chữ trong ô số, cân bì lớn hơn cân tổng, hoặc mã nhà máy không có trong danh mục. Mỗi dòng bị cách ly ghi rõ tất cả lý do.

## Ai sửa và trong bao lâu
Đầu mối dữ liệu của nhà máy sửa dòng bị cách ly trong vòng 2 ngày làm việc. Sau khi sửa, file được gửi lại và pipeline tự nạp bản mới mà không tạo dòng trùng.

## Nhà cung cấp chưa có trong danh mục
Phiếu cân của nhà cung cấp chưa có trong danh mục vẫn được ghi nhận nhưng gắn cảnh báo. Phòng mua bổ sung nhà cung cấp vào danh mục trong lần cập nhật kế tiếp.
