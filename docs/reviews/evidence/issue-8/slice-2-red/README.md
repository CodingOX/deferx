Slice 2 RED 未独立产生。

原因：Slice 1 最小实现已用 `status IN (0, 1)` 查询活跃快照，未知 ID / 未知键 / 终态自然为空，PROCESSING 行也已映射为 `ActiveTaskStatus.PROCESSING`。

本切片仅补断言并直接 GREEN，未改生产代码。见 `../slice-2-green/`。
