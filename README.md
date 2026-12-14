# OpenSearch-VL 训练集 · Kimi K3.1 三列版

[完整训练集下载页](https://github.com/Michael-Salon/Relax_opensource_data/releases/tag/opensearch-vl-k31-v1)

这份非官方转换版包含 34,607 条多轮训练轨迹，图片以 PNG 字节嵌入。下载后得到一个 Parquet 文件，共 9,994,581,265 字节。它只包含训练集。

## 一次下载完整文件

在有约 11 GB 可用空间的目录中执行以下命令。下载工具使用 Python 3 标准库，不需要 Git LFS。网络中断后，在原目录再运行一次即可继续。

```bash
curl -fL https://github.com/Michael-Salon/Relax_opensource_data/releases/download/opensearch-vl-k31-v1/download.py -o download.py && python3 download.py
```

GitHub Release 限制单个附件的大小，因此文件按字节分段存储。下载工具按顺序写入、校验每段并核对完整文件的 SHA-256。各段无法单独作为 Parquet 打开。

- 输出文件名为 `OpenSearch-VL-K31-train-00000-of-00001_converted_noextract.parquet`
- SHA-256 为 `bc0643cb5c8449caead46be535c18bd3ce5884ce445f9d5ae1cd0289271a5a82`

## 读取数据

| 列名 | Arrow 类型 | 内容 |
| --- | --- | --- |
| prompt | `list<struct<role: string, content: string>>` | 最后一条助手回答之前的历史，包含之前的工具调用与返回 |
| image | `list<binary>` | 按对话中图片占位符的顺序排列的 PNG 字节 |
| label | `large_string` | 最后一条助手回答，保留推理和答案标记 |

安装 PyArrow 后可以按批次读取。

```python
import pyarrow.parquet as pq

data = pq.ParquetFile("OpenSearch-VL-K31-train-00000-of-00001_converted_noextract.parquet")
assert data.metadata.num_rows == 34607
row = next(data.iter_batches(batch_size=1)).to_pylist()[0]
print(len(row["prompt"]), len(row["image"]), len(row["label"]))
```

## 数据来源与转换

上游为 [OpenSearch-VL/Search-VL-SFT-36K](https://huggingface.co/datasets/OpenSearch-VL/Search-VL-SFT-36K/tree/2c1c460af4fa15bd63210cbf426a96664b959944)。原始 36,592 条记录经过筛选，排除 1,921 条，另留出验证和测试各 32 条。转换保留多轮对话，将推理文本放入 `<think>` 标记，并将工具返回放入用户消息的 `<tool_response>` 标记。三列文件没有独立工具定义或多轮监督掩码。

请引用 [OpenSearch-VL 论文](https://arxiv.org/abs/2605.05185)，并查看[上游数据说明](https://huggingface.co/datasets/OpenSearch-VL/Search-VL-SFT-36K)。上游项目对其新增内容标注 Apache 2.0，第三方图片与检索内容的具体授权范围尚未逐项核实。本仓库不对这些材料另行授予许可。

